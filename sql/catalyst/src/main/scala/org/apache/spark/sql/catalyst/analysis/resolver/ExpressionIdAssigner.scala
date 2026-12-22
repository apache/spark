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

package org.apache.spark.sql.catalyst.analysis.resolver

import java.util.{ArrayDeque, HashMap, HashSet}

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeReference,
  Exists,
  ExprId,
  ListQuery,
  NamedExpression,
  NamedLambdaVariable,
  ScalarSubquery,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.plans.logical.{CTERelationRef, LeafNode}
import org.apache.spark.sql.catalyst.trees.CurrentOrigin.withOrigin
import org.apache.spark.sql.errors.QueryCompilationErrors

/**
 * [[ExpressionIdAssigner]] is used by the [[ExpressionResolver]] to assign unique expression IDs to
 * [[NamedExpression]]s ([[AttributeReference]]s and [[Alias]]es). This is necessary to ensure
 * that Optimizer performs its work correctly and does not produce correctness issues.
 *
 * The framework works the following way:
 *  - Each leaf operator must have globally unique output IDs (even if it's the same table, view,
 *    or CTE).
 *  - The [[AttributeReference]]s get propagated "upwards" through the operator tree with their IDs
 *    preserved. In case of correlated subqueries [[AttributeReference]]s may propagate downwards
 *    from the outer scope to the point of correlated reference in the subquery. Currently only
 *    one level of correlation is supported.
 *  - Each [[Alias]] gets assigned a new globally unique ID and it sticks with it after it gets
 *    converted to an [[AttributeReference]] when it is outputted from the operator that produced
 *    it.
 *  - Any operator may have [[AttributeReference]]s with the same IDs in its output given it is the
 *    same attribute.
 * Thus, **no multi-child operator may have children with conflicting [[AttributeReference]] IDs**.
 * In other words, two subtrees must not output the [[AttributeReference]]s with the same IDs, since
 * relations, views and CTEs all output unique attributes, and [[Alias]]es get assigned new IDs as
 * well. [[ExpressionIdAssigner.assertOutputsHaveNoConflictingExpressionIds]] is used to assert this
 * invariant.
 *
 * For SQL queries, this framework provides correctness just by reallocating relation outputs and
 * by validating the invariants mentioned above. Reallocation is done in
 * [[Resolver.handleLeafOperator]]. If all the relations (even if it's the same table) have unique
 * output IDs, the expression ID assignment will be correct, because there are no duplicate IDs in
 * a pure unresolved tree. The old ID -> new ID mapping is not needed in this case.
 * For example, consider this query:
 *
 * {{{
 * SELECT * FROM t AS t1 CROSS JOIN t AS t2 ON t1.col1 = t2.col1
 * }}}
 *
 * The analyzed plan should be:
 * {{{
 * Project [col1#0, col2#1, col1#2, col2#3]
 * +- Join Cross, (col1#0 = col1#2)
 *    :- SubqueryAlias t1
 *    :   +- Relation t[col1#0,col2#1] parquet
 *    +- SubqueryAlias t2
 *        +- Relation t[col1#2,col2#3] parquet
 * }}}
 *
 * and not:
 * {{{
 * Project [col1#0, col2#1, col1#0, col2#1]
 * +- Join Cross, (col1#0 = col1#0)
 *    :- SubqueryAlias t1
 *    :   +- Relation t[col1#0,col2#1] parquet
 *    +- SubqueryAlias t2
 *        +- Relation t[col1#0,col2#1] parquet
 * }}}
 *
 * Because in the latter case the join condition is always true.
 *
 * For DataFrame programs we need the full power of [[ExpressionIdAssigner]], and old ID -> new ID
 * mapping comes in handy, because DataFrame programs pass _partially_ resolved plans to the
 * [[Resolver]], which may consist of duplicate subtrees, and thus will have already assigned
 * expression IDs. These already resolved duplicate subtrees with assigned IDs will conflict.
 * Hence, we need to reallocate all the leaf node outputs _and_ remap old IDs to the new ones.
 * Also, DataFrame programs may introduce the same [[Alias]]es in different parts of the query plan,
 * so we just reallocate all the [[Alias]]es.
 *
 * For example, consider this DataFrame program:
 *
 * {{{
 * spark.range(0, 10).select($"id").write.format("parquet").saveAsTable("t")
 * val alias = ($"id" + 1).as("id")
 * spark.table("t").select(alias).select(alias)
 * }}}
 *
 * The analyzed plan should be:
 * {{{
 * Project [(id#6L + cast(1 as bigint)) AS id#13L]
 * +- Project [(id#4L + cast(1 as bigint)) AS id#6L]
 *    +- SubqueryAlias spark_catalog.default.t
 *       +- Relation spark_catalog.default.t[id#4L] parquet
 * }}}
 *
 * and not:
 * {{{
 * Project [(id#6L + cast(1 as bigint)) AS id#6L]
 * +- Project [(id#4L + cast(1 as bigint)) AS id#6L]
 *    +- SubqueryAlias spark_catalog.default.t
 *       +- Relation spark_catalog.default.t[id#4L] parquet
 * }}}
 *
 * Because the latter case will confuse the Optimizer and the top [[Project]] will be eliminated
 * leading to incorrect result.
 *
 * In case of partially resolved DataFrame subtrees with correlated subqueries inside we need to
 * remap [[OuterReference]]s as well:
 *
 * {{{
 * val df = spark.sql("""
 *   SELECT * FROM t1 WHERE EXISTS (
 *     SELECT * FROM t2 WHERE t2.id == t1.id
 *   )
 * """)
 * df.union(df)
 * }}}
 *
 * The analyzed plan should be:
 * {{{
 * Union false, false
 * :- Project [id#1]
 * :  +- Filter exists#9 [id#1]
 * :     :  +- Project [id#16]
 * :     :     +- Filter (id#16 = outer(id#1))
 * :     :        +- SubqueryAlias spark_catalog.default.t2
 * :     :           +- Relation spark_catalog.default.t2[id#16] parquet
 * :     +- SubqueryAlias spark_catalog.default.t1
 * :        +- Relation spark_catalog.default.t1[id#1] parquet
 * +- Project [id#17 AS id#19]
 *    +- Project [id#17]
 *       +- Filter exists#9 [id#17]
 *          :  +- Project [id#18]
 *          :     +- Filter (id#18 = outer(id#17))
 *          :        +- SubqueryAlias spark_catalog.default.t2
 *          :           +- Relation spark_catalog.default.t2[id#18] parquet
 *          +- SubqueryAlias spark_catalog.default.t1
 *             +- Relation spark_catalog.default.t1[id#17] parquet
 * }}}
 *
 * Note how id#17 is the same in outer branch and in a subquery - is was properly remapped, because
 * the right subtree of [[Union]] contained identical expression IDs as the left subtree. That's
 * why we pass main mapping as outer mapping to the correlated subquery branch.
 *
 * There's an important caveat here: those branches of a logical plan tree where outputs do not
 * conflict. We should preserve expression IDs on those branches wherever possible because
 * DataFrames may reference each other using their attributes. This also makes sense for
 * performance reasons.
 *
 * Consider this example:
 *
 * {{{
 * val df1 = spark.range(0, 10).select($"id")
 * val df2 = spark.range(5, 15).select($"id")
 * df1.union(df2).filter(df1("id") === 5)
 * }}}
 *
 * In this example `df("id")` references lower `id` attribute by expression ID, so `union` must not
 * reassign expression IDs in `df1` (left child). Referencing `df2` (right child) is not supported
 * in Spark, because [[Union]] does not output it, but we don't have to regenerate expression IDs
 * in that branch either.
 *
 * However:
 *
 * {{{
 * val df1 = spark.range(0, 10).select($"id")
 * df1.union(df1).filter(df1("id") === 5)
 * }}}
 *
 * Here we need to regenerate expression IDs in the right branch, because those would conflict
 * (both branches are the same plan). Expression IDs in the left branch may be preserved.
 *
 * CTE references are handled in a special way to stay compatible with the fixed-point Analyzer.
 * First [[CTERelationRef]] that we meet in the query plan can preserve its output expression IDs,
 * and the plan will be inlined by the [[InlineCTE]] without any artificial [[Alias]]es that
 * "stitch" expression IDs together. This way we ensure that Optimizer behavior is the same as
 * after the fixed-point Analyzer and that no extra projections are introduced.
 *
 * The [[ExpressionIdAssigner]] covers both SQL and DataFrame scenarios with single approach and is
 * integrated into the single-pass analysis framework.
 *
 * The [[ExpressionIdAssigner]] is used in the following way:
 *  - When the [[Resolver]] traverses the tree downwards prior to starting bottom-up analysis,
 *    we build the [[mappingStack]] by calling [[pushMapping]].
 *    for every child of a multi-child operator, so we have a separate stack entry (separate
 *    mapping) for each branch. This way sibling branches' mappings are isolated from each other and
 *    attribute IDs are reused only within the same branch. Initially we push `None`, because
 *    the mapping needs to be initialized later with the correct output of a resolved operator.
 *  - When the bottom-up analysis starts, we assign IDs to all the [[NamedExpression]]s which are
 *    present in operators starting from the [[LeafNode]]s using [[mapExpression]].
 *    [[createMappingForLeafOperator]] is called right after each [[LeafNode]] is resolved, and
 *    first remapped attributes come from that [[LeafNode]]. This is done if leaf operator output
 *    doesn't conflict with `globalExpressionIds`.
 *  - Once the child branch is resolved, a code block started with [[pushMapping]] ends by calling
 *    [[popMapping]].
 *  - After the multi-child operator is resolved, we call [[createMappingFromChildMappings]] to
 *    initialize the mapping with attributes collected in [[popMapping]] with
 *    `collectChildMapping = true`.
 *  - While traversing the expression tree, we may meet a [[SubqueryExpression]] and resolve its
 *    plan. In this case we call [[pushMapping]] with `isSubqueryRoot = true` to pass the current
 *    mapping as outer mapping to the subquery branches. Any subquery branch may reference
 *    outer attributes, so if `isSubqueryRoot` is `false`, we pass the previous `outerMapping` to
 *    lower branches. For every subquery level, the current `mapping` becomes the new
 *    `outerMapping` for the next level.
 *  - Continue remapping expressions until we reach the root of the operator tree.
 */
class ExpressionIdAssigner {
  private val globalExpressionIds = new HashSet[ExprId]
  private val cteRelationRefOutputIds = new HashSet[ExprId]
  // The expression ID that each output attribute of a read of a relation or a persistent view that
  // the query names had before it got a new one, for the first read of that relation or view in a
  // query, subquery or view body, see [[originalExpressionId]].
  private val originalExpressionIds = new HashMap[ExprId, ExprId]
  // The output expression IDs of the first read of each persistent view in the query, see
  // [[registerViewRead]].
  private val firstViewReadOutputIds = new HashMap[TableIdentifier, Seq[ExprId]]

  private val mappingStack = new ExpressionIdAssigner.Stack
  mappingStack.push(ExpressionIdAssigner.StackEntry())

  /**
   * Push new mapping entry into the `mappingStack` to make sure that each operator branch uses an
   * isolated expression ID mapping.
   *
   * @param isSubqueryRoot whether the new branch is related to a subquery root.
   *   If the new branch is not related to a subquery root, we propagate `outerMapping` itself,
   *   because any nested subquery operator may reference outer attributes.
   *   If the new branch is related to a subquery root, we propagate current `mapping` as the new
   *   `outerMapping` for the next level.
   *   The branches of a query or subquery share its `reads`, and a subquery root starts new
   *   ones, which [[popMapping]] ends, see [[originalExpressionId]].
   */
  def pushMapping(isSubqueryRoot: Boolean = false): Unit = {
    val currentStackEntry = mappingStack.peek()

    val outerMapping = if (isSubqueryRoot) {
      mergeCurrentAndOuterMappings(
        outerMapping = currentStackEntry.outerMapping,
        currentMapping = currentStackEntry.mapping
      )
    } else {
      currentStackEntry.outerMapping
    }

    val reads = if (isSubqueryRoot) {
      new ExpressionIdAssigner.Reads
    } else {
      currentStackEntry.reads
    }

    mappingStack.push(
      ExpressionIdAssigner.StackEntry(
        outerMapping = outerMapping,
        reads = reads,
        isSubqueryRoot = isSubqueryRoot
      )
    )
  }

  /**
   * Pop a mapping from the `mappingStack`.
   *
   * @param collectChildMapping whether to collect a child mapping into the current stack entry.
   *   This is used in multi-child operators to automatically propagate mapped expression IDs
   *   upwards using [[createMappingFromChildMappings]].
   * @param oldOutputSet a special parameter used when [[popMapping]] is called while reassigning
   *   expression IDs in optimized plans. oldOutputSet contains the original output `ExprId`s for
   *   the current child plan. If it is not empty, [[popMapping]] filters out Ids not related to the
   *   original outputSet and only maintains the mapping from original oldId to new Id and new Id to
   *   itself.
   *   This is useful because certain optimization plans may contain duplicated `ExprId`s covered
   *   with aliases from different branches. E.g:
   *   {{{
   *     Join LeftOuter [a#1 = a#2]
   *     - Aggregate [a#1] [a#1 as a#2]
   *       - Project [a#1]
   *         - Scan
   *     + Project [a#1]
   *       + Scan
   *   }}}
   *   It is important that we don't collect mappings including a#1 from the left child and collect
   *   new mapping for a#1 from the right child of the join.
   *   When oldOutputSet is empty, do not do any filtering of current `childMapping`.
   * @param dropRereadsAtOnce for a subquery root, whether the original expression IDs of the
   *   reads of the subquery that the enclosing query or subquery has already read are dropped at
   *   once rather than before the enclosing subquery pads its comparisons, see [[endReads]].
   *
   * Popping the mapping of a subquery root ends the reads of the subquery, see [[endReads]].
   */
  def popMapping(
      collectChildMapping: Boolean = false,
      oldOutputSet: Set[ExprId] = Set.empty,
      dropRereadsAtOnce: Boolean = false): Unit = {
    val childStackEntry = mappingStack.pop()

    if (childStackEntry.isSubqueryRoot) {
      endReads(
        reads = childStackEntry.reads,
        enclosingReads = mappingStack.peek().reads,
        dropRereadsAtOnce = dropRereadsAtOnce,
        joinEnclosingReads = false
      )
    }

    if (collectChildMapping) {
      childStackEntry.mapping match {
        case Some(childMapping) =>
          val outputChildMapping = if (oldOutputSet.nonEmpty) {
            val filtered = new ExpressionIdAssigner.Mapping
            childMapping.forEach { (oldId, newId) =>
              if (oldOutputSet.contains(oldId)) {
                filtered.put(oldId, newId)
                filtered.put(newId, newId)
              }
            }
            filtered
          } else {
            childMapping
          }
          val currentStackEntry = mappingStack.peek()
          currentStackEntry.childMappings.push(outputChildMapping)
        case None =>
      }
    }
  }

  /**
   * Create mapping for the given `newOperator` that replaces the `oldOperator`. This is used by
   * the [[Resolver]] after a certain [[LeafNode]] is resolved to make sure that leaf node outputs
   * in the query don't have conflicting expression IDs. Both `output` and `metadataOutput`
   * attributes are registered in the mapping.
   *
   * `oldOperator` is present for already resolved subtrees (e.g. DataFrames), but for SQL queries
   * it will be `None`, because that logical plan is analyzed for the first time.
   *
   * `readsNamedRelation` is whether `newOperator` reads a relation that the query names, as
   * opposed to e.g. a CTE reference or a leaf operator of a DataFrame. For such a read, it also
   * records the expression IDs that the output of `oldOperator` had, if it is the first read of
   * them in the current query, subquery or view body, see [[originalExpressionId]].
   */
  def createMappingForLeafOperator(
      newOperator: LeafNode,
      oldOperator: Option[LeafNode] = None,
      readsNamedRelation: Boolean = false): Unit = {
    if (mappingStack.peek().mapping.isDefined) {
      throw SparkException.internalError(
        "Attempt to overwrite existing mapping. " +
        s"New operator: $newOperator, old operator: $oldOperator"
      )
    }

    val newMapping = new ExpressionIdAssigner.Mapping
    oldOperator match {
      case Some(oldOperator) =>
        if (newOperator.output.length != oldOperator.output.length) {
          throw SparkException.internalError(
            "Outputs have different lengths. " +
            s"New operator: $newOperator, old operator: $oldOperator"
          )
        }

        val isFirstRead = readsNamedRelation && oldOperator.output.forall { attribute =>
          !mappingStack.peek().reads.readExpressionIds.contains(attribute.exprId)
        }

        newOperator.output.zip(oldOperator.output).foreach {
          case (newAttribute, oldAttribute) =>
            newMapping.put(oldAttribute.exprId, newAttribute.exprId)
            newMapping.put(newAttribute.exprId, newAttribute.exprId)

            registerLeafOperatorAttribute(newOperator, newAttribute)
            if (readsNamedRelation) {
              registerReadAttribute(newAttribute, oldAttribute, isFirstRead)
            }
        }

        if (newOperator.metadataOutput.length != oldOperator.metadataOutput.length) {
          throw SparkException.internalError(
            "Metadata outputs have different lengths. " +
            s"New operator: $newOperator, old operator: $oldOperator"
          )
        }

        newOperator.metadataOutput.zip(oldOperator.metadataOutput).foreach {
          case (newAttribute, oldAttribute) =>
            newMapping.put(oldAttribute.exprId, newAttribute.exprId)
            newMapping.put(newAttribute.exprId, newAttribute.exprId)

            registerLeafOperatorAttribute(newOperator, newAttribute)
            if (readsNamedRelation) {
              registerReadAttribute(newAttribute, oldAttribute, isFirstRead)
            }
        }
      case None =>
        newOperator.output.foreach { newAttribute =>
          newMapping.put(newAttribute.exprId, newAttribute.exprId)

          registerLeafOperatorAttribute(newOperator, newAttribute)
          if (readsNamedRelation) {
            registerReadAttribute(newAttribute, newAttribute, isFirstRead = true)
          }
        }

        newOperator.metadataOutput.foreach { newAttribute =>
          newMapping.put(newAttribute.exprId, newAttribute.exprId)

          registerLeafOperatorAttribute(newOperator, newAttribute)
          if (readsNamedRelation) {
            registerReadAttribute(newAttribute, newAttribute, isFirstRead = true)
          }
        }
    }

    setCurrentMapping(newMapping)
  }

  /** Runs `body` with an empty mapping for an expression resolved outside an operator tree. */
  def withMappingForStandaloneExpression[T](body: => T): T = {
    pushMapping()
    try {
      if (mappingStack.peek().mapping.isDefined) {
        throw SparkException.internalError(
          "Attempt to overwrite existing mapping for a standalone expression"
        )
      }

      setCurrentMapping(new ExpressionIdAssigner.Mapping)
      body
    } finally {
      popMapping()
    }
  }

  /**
   * Create new mapping in current scope based on collected child mappings. The calling code
   * must pass `collectChildMapping = true` to all the [[popMapping]] calls beforehand.
   *
   * In case branches of a multi-child operator that is being resolved contain duplicate IDs, the
   * child mappings will have collisions during this merge operation. We need to decide which of
   * the new IDs get the priority for the old ID. This is done based on the IDs that are actually
   * outputted into the multi-child operator. This information is provided with `newOutputIds`.
   *
   * The principles:
   * 1. If the destination ID is present in `newOutputIds`, we treat it as a higher priority over
   *   the ID that is "hidden" in the logical plan branch.
   * 2. If both destination IDs are present in `newOutputIds`, we prioritize the identity mapping -
   *   the new ID which is equal to the old ID, and not the "remapping". This is valid in SQL
   *   because we are dealing with a fully unresolved plan and the remapping is not needed.
   *   DataFrame queries that contain a self-join or a self-union and are referencing the same
   *   attribute from both branches will fail (which is expected).
   * 3. We iterate over child mappings from right to left, prioritizing IDs from the left, because
   *   that's how multi-child operators like [[Join]] or [[Union]] propagate IDs upwards.
   *
   * Example 1:
   * {{{
   * val df1 = spark.range(0, 10)
   * val df2 = df1.select(($"id" + 1).as("id"))
   *
   * // Both branches originate from the same `df1`, and have duplicate IDs, so right branch IDs
   * // are regenedated. Thus, it's important to prioritize left mapping values for the same keys.
   * val df3 = df2.join(df1, "id")
   *
   * // This succeeds because left branch IDs are preserved.
   * df3.where(df2("id") === 1)
   *
   * // This fails because right branch IDs are regenerated.
   * df3.where(df1("id") === 1)
   * }}}
   *
   * Example 2:
   * {{{
   * val df1 = spark.range(10).withColumn("a", lit(0))
   *
   * // "a" is aliased to "b" and gets a new expression ID.
   * val df2 = df1.withColumnRenamed("a", "b")
   *
   * // Both types of self-join work, despite the fact that they contain duplicate IDs for "a".
   * // This is because ExpressionIdAssigner knows that "a" is outputted from the "df1" branch,
   * // and therefore that mapping is the priority one.
   * df1.join(df2, df1("a") === df2("b"))
   * df2.join(df1, df2("b") === df1("a"))
   * }}}
   *
   * Example 3:
   * {{{
   * -- In this query CTE references a table which is also present in a JOIN. First, CTE definition
   * -- is analyzed with `t1` inside. Let's say it outputs col1#0. Once we get to a left JOIN child,
   * -- which is also `t1`, we know that expression IDs in `t1` have to be regenerated to col#1
   * -- because it's a duplicate relation. After resolving the JOIN, we are left with (#0 -> #0),
   * -- (#1 -> #1) and (#0 -> #1) mappings. Also, JOIN outputs both #0 and #1. This is an example
   * -- of principle 2. when identity (#0 -> #0) and (#1 -> #1) mappings have to be prioritized,
   * -- because (#0 -> #1) is a remapping and not needed in SQL.
   * SELECT * FROM (
   *   WITH cte1 AS (SELECT * FROM t1) SELECT t1.col1 FROM t1 JOIN cte1 USING (col1)
   * );
   * }}}
   *
   * When `mergeIntoExisting` is true, we merge child mappings into an existing mapping entry
   * instead of creating a new one. This setting is used when resolving [[LateralJoin]]s.
   */
  def createMappingFromChildMappings(
      newOutputIds: Set[ExprId],
      mergeIntoExisting: Boolean = false): Unit = {
    if (!mergeIntoExisting && mappingStack.peek().mapping.isDefined) {
      throw SparkException.internalError(
        "Attempt to overwrite existing mapping with child mappings"
      )
    }

    val currentStackEntry = mappingStack.peek()
    if (currentStackEntry.childMappings.isEmpty) {
      throw SparkException.internalError("No child mappings to create new current mapping")
    }

    val newMapping = if (mergeIntoExisting) {
      currentStackEntry.mapping.get
    } else {
      new ExpressionIdAssigner.Mapping
    }

    while (!currentStackEntry.childMappings.isEmpty) {
      val nextMapping = currentStackEntry.childMappings.pop()

      nextMapping.forEach {
        case (oldId, remappedId) =>
          updateNewMapping(
            newMapping = newMapping,
            oldId = oldId,
            remappedId = remappedId,
            newOutputIds = newOutputIds
          )
      }
    }

    setCurrentMapping(newMapping)
  }

  /**
   * Assign a correct ID to the given [[originalExpression]] and return a new instance of that
   * expression, or return a corresponding new instance of the same attribute, that was previously
   * reallocated and is present in the current [[mappingStack]] entry.
   *
   * For [[Alias]]es: Try to preserve it if the alias ID doesn't conflict with
   * `globalExpressionIds`. Conflicting [[Alias]] IDs are never acceptable. In case of such
   * a conflict, or if `alwaysUpdateAlias` is true, we reallocate with a new ID and return
   * that instance.
   *
   * For [[NamedLambdaVariable]]s: Always preserve the ID and map it to itself in the current
   * mapping. Conflicting [[NamedLambdaVariable]] IDs can't appear in the plan since those are
   * generated randomly and are unique by design (bound to the function in which they appear).
   *
   * For [[AttributeReference]]s:
   *  - If `allowUpdatesForAttributeReferences` is false, all attributes will be mapped according
   *  to the [[mappingStack]] entry and an exception will be thrown if no mapping for the attribute
   *  is found. This is useful for operators that always introduce new attributes (if any) via
   *  [[Alias]]s, e.g. [[Project]].
   *  - If `allowUpdatesForAttributeReferences` is true, the logic is very similar to [[Alias]]es.
   *  Try to preserve the attribute if the attribute's ID doesn't conflict with
   *  `globalExpressionIds`. Otherwise, reallocate with a new ID and return that instance.
   *  This is useful for operators that always introduce new attributes (if any) via resolved
   *  children rather than [[Alias]]es.
   *
   * When remapping the provided expressions, we don't replace them with the previously seen
   * attributes, but replace their IDs ([[NamedExpression.withExprId]]). This is done to preserve
   * the properties of attributes at a certain point in the query plan. Examples where it's
   * important:
   *
   * 1) Preserve the name case. In Spark the "requested" name takes precedence over the "original"
   * name:
   *
   * {{{
   * -- The output schema is [col1, COL1]
   * SELECT col1, COL1 FROM VALUES (1);
   * }}}
   *
   * 2) Preserve the metadata:
   *
   * {{{
   * // Metadata "m1" remains, "m2" gets overwritten by the specified schema, "m3" is newly added.
   * val metadata1 = new MetadataBuilder().putString("m1", "1").putString("m2", "2").build()
   * val metadata2 = new MetadataBuilder().putString("m2", "3").putString("m3", "4").build()
   * val schema = new StructType().add("a", IntegerType, nullable = true, metadata = metadata2)
   * val df =
   *   spark.sql("SELECT col1 FROM VALUES (1)").select(col("col1").as("a", metadata1)).to(schema)
   * }}}
   *
   * When resolving partially resolved DataFrame plans, we sometimes may meet a duplicate
   * [[Alias]]. Every [[Alias]] in the logical plan has to have a unique expression ID. If those
   * aliases are not in the same mapping (different logical plan branches or different subqueries),
   * we can reallocate both and create mappings for each of those IDs, because those won't conflict
   * (the mappings are isolated). However, if we meet a duplicate alias in the same logical plan
   * branch, we need to decide which expression ID takes over, because there's a key clash in the
   * mapping (old -> new1, old -> new2). Usually we need the latter one, because, as in the example
   * from the class doc about a duplicate alias in different [[Project]]s, that is the one that
   * is referenced above. However, some parts of the logical plan do not leak any references
   * outside (nothing can be referenced from those parts). One example is grouping expression
   * in [[Aggregate]]. If groping expressions are created from a DataFrame API, they may contain
   * [[Alias]]es with the same IDs as in the related aggregate expressions. Since grouping
   * expressions are resolved after the aggregate expressions, we don't want the latter alias IDs
   * to take over. Hence, we set `prioritizeOldDuplicateAliasId` to `true` when resolving grouping
   * expressions and do not track the new alias, since it cannot be referenced again. And if this
   * alias is referenced for some reason, we will throw a "dangling attribute reference" error.
   *
   * In the following example Spark Connect DataFrames produce a duplicate alias mentioned above:
   * {{{
   * df.groupBy($"a", $"b".as("sum_d")).agg(Map.empty[String, String])
   * }}}
   *
   * `alwaysUpdateAttributeReferences` and `alwaysMaintainAttributeReferences` are used when
   * reassigning expression ids for optimized plans.
   * Setting `alwaysUpdateAttributeReferences` to true ensures that a new expression id is assigned
   * to the input expression when it is not in the current mapping, regardless of whether it is in
   * `globalExpressionIds` or not. This is usually used for new attributes generated from special
   * operators like `Generate`, `Expand`, `UnionLoop`, etc.
   * For example, when optimization rules duplicate plans and reassign the expression ids in the
   * duplicate plan, they expect all the attributes in the duplicate plan to get new expression ids
   * except for AggregateExpressions used in Partial Aggregates.
   * {{{
   * plan:
   * Project [out#1, null AS NULL#2, 'column' AS column#3]
   * +- Generate explode(array(1, 2)), false, [out#1]
   *    +- OneRowRelation
   *
   * We want all the expression ids in the plan to get reassigned.
   * target result:
   * Project [out#4, null AS NULL#5, 'column' AS column#6]
   * +- Generate explode(array(1, 2)), false, [out#4]
   *    +- OneRowRelation
   * }}}
   * We want `out#1` to be reassigned to `out#4` in the above example even if `out#1` is not in
   * the `globalExpressionIds` generated from the input plan. In this case we need to set
   * `alwaysUpdateAttributeReferences` to true.
   *
   * Setting `alwaysMaintainAttributeReferences` to true ensures that we always keep the original
   * expression id, regardless of whether it is in `globalExpressionIds` or not. This is used to
   * keep the intermediate results of [[Partial]]/[[PartialMerge]] mode [[AggregateExpression]]s
   * unchanged. Analyzer usecase does not need this feature as [[Partial]]/[[PartialMerge]] mode
   * [[AggregateExpression]] only appear after optimization.
   */
  def mapExpression[NamedExpressionType <: NamedExpression](
      originalExpression: NamedExpressionType,
      alwaysUpdateAlias: Boolean = false,
      allowUpdatesForAttributeReferences: Boolean = false,
      alwaysUpdateAttributeReferences: Boolean = false,
      alwaysMaintainAttributeReferences: Boolean = false,
      prioritizeOldDuplicateAliasId: Boolean = false): NamedExpressionType = {
    if (mappingStack.peek().mapping.isEmpty) {
      throw SparkException.internalError(
        s"""Expression ID mapping doesn't exist. Please first call
           |createMappingForLeafOperator(...) for leaf nodes or
           |createMappingFromChildMappings(...) for multi-child nodes.
           |Original expression: $originalExpression""".stripMargin
      )
    }

    val currentMapping = mappingStack.peek().mapping.get

    val resultExpression = originalExpression match {
      case alias: Alias if (globalExpressionIds.contains(alias.exprId) || alwaysUpdateAlias) =>
        val newAlias = newAliasInstance(alias)

        if (!prioritizeOldDuplicateAliasId || !currentMapping.containsKey(alias.exprId)) {
          currentMapping.put(alias.exprId, newAlias.exprId)
          currentMapping.put(newAlias.exprId, newAlias.exprId)
        }
        globalExpressionIds.add(newAlias.exprId)
        newAlias
      case alias: Alias =>
        currentMapping.put(alias.exprId, alias.exprId)
        globalExpressionIds.add(alias.exprId)

        alias
      case namedLambdaVariable: NamedLambdaVariable =>
        currentMapping.put(namedLambdaVariable.exprId, namedLambdaVariable.exprId)
        globalExpressionIds.add(namedLambdaVariable.exprId)

        namedLambdaVariable
      case attributeReference: AttributeReference =>
        currentMapping.get(attributeReference.exprId) match {
          case null if allowUpdatesForAttributeReferences =>
            if (globalExpressionIds.contains(attributeReference.exprId) ||
                alwaysUpdateAttributeReferences) {
              val newAttribute = attributeReference.newInstance()
              currentMapping.put(attributeReference.exprId, newAttribute.exprId)
              currentMapping.put(newAttribute.exprId, newAttribute.exprId)
              globalExpressionIds.add(newAttribute.exprId)
              newAttribute
            } else {
              currentMapping.put(attributeReference.exprId, attributeReference.exprId)
              globalExpressionIds.add(attributeReference.exprId)
              attributeReference
            }
          case null if alwaysMaintainAttributeReferences =>
            currentMapping.put(attributeReference.exprId, attributeReference.exprId)
            globalExpressionIds.add(attributeReference.exprId)
            attributeReference
          case null =>
            throw SparkException.internalError(
              s"Encountered a dangling attribute reference $attributeReference"
            )
          case mappedExpressionId =>
            attributeReference.withExprId(mappedExpressionId)
        }
      case _ =>
        throw QueryCompilationErrors.unsupportedSinglePassAnalyzerFeature(
          s"${originalExpression.getClass} expression ID assignment"
        )
    }

    resultExpression.asInstanceOf[NamedExpressionType]
  }

  /**
   * Map [[AttributeReference]] which is a child of [[OuterReference]]. When [[ExpressionResolver]]
   * meets an attribute under a resolved [[OuterReference]], it remaps it using the outer
   * mapping passed from the parent plan of the [[SubqueryExpression]] that is currently being
   * re-analyzed. This mapping must exist, as well as a mapped expression ID. Otherwise we met a
   * danging outer reference, which is an internal error, unless `ignoreAbsent` is true (in which
   * case we return the input without changes).
   */
  def mapOuterReference(
      attributeReference: AttributeReference,
      ignoreAbsent: Boolean = false): AttributeReference = {
    if (mappingStack.peek().outerMapping.isEmpty) {
      if (ignoreAbsent) {
        attributeReference
      } else {
        throw SparkException.internalError(
          "Outer expression ID mapping doesn't exist while remapping outer reference " +
          s"$attributeReference"
        )
      }
    } else {
      mappingStack.peek().outerMapping.get.get(attributeReference.exprId) match {
        case null =>
          if (!ignoreAbsent) {
            throw SparkException.internalError(
              s"No mapped expression ID for outer reference $attributeReference"
            )
          }
          attributeReference
        case mappedExpressionId =>
          attributeReference.withExprId(mappedExpressionId)
      }
    }
  }

  /**
   * Returns `true` if expression IDs for the current [[LeafNode]] should be preserved. This is
   * important for DataFrames that reference columns by their IDs. See class doc for more details.
   *
   * Expression IDs of outputs of the first CTE reference are not regenerated for compatibility
   * with the fixed-point Analyzer.
   */
  def shouldPreserveLeafOperatorIds(leafOperator: LeafNode): Boolean = {
    leafOperator match {
      case cteRelationRef: CTERelationRef =>
        cteRelationRef.output.forall { attribute =>
          !cteRelationRefOutputIds.contains(attribute.exprId)
        }
      case _ =>
        leafOperator.output.forall { attribute =>
          !globalExpressionIds.contains(attribute.exprId)
        }
    }
  }

  /**
   * Returns the expression ID that the output attribute of a leaf operator with `exprId` had
   * before [[Resolver.handleLeafOperator]] gave it a new one, if the leaf operator reads a
   * relation that the query names and is the first read of that output in its query, subquery or
   * view body, or `exprId` itself otherwise. For the output of a read of a persistent view, it is
   * the expression ID of the output of the first read of that view in the query, see
   * [[registerViewRead]].
   *
   * The fixed-point Analyzer looks up the relations that a subquery names while it resolves the
   * plan of the subquery on its own, and it analyzes a view body on its own too. There the first
   * read of a relation keeps the expression IDs of the relation, as the first read of it in the
   * outer query does, and the other reads get new expression IDs (see [[DeduplicateRelations]]),
   * as does the read in the subquery once the outer query is deduplicated after that. So two
   * attributes with the same original expression ID are the same attribute to the fixed-point
   * Analyzer while it resolves a subquery, e.g. `t.c` and `t2.c` in
   * `SELECT EXISTS (SELECT 1 FROM t AS t2 WHERE t.c = t2.c) FROM t`.
   *
   * When the resolution of a subquery ends, the original expression IDs of its reads of the
   * relations and views that its enclosing query or subquery has already read are dropped before
   * the enclosing subquery pads its comparisons, see [[endReads]]: the fixed-point Analyzer
   * deduplicates the plan of a subquery before it pads it, which gives such a read new expression
   * IDs, e.g. `b.c` in
   * {{{
   *   SELECT EXISTS (SELECT 1 FROM t AS a WHERE t.c IN (SELECT b.c FROM t AS b)) FROM t
   * }}}
   * They are dropped at once for a LATERAL subquery whose output overlaps with the output of the
   * left side of its [[LateralJoin]], which the fixed-point Analyzer does not resolve until the
   * read gets new expression IDs, so that a subquery above the join sees them renewed, e.g. `l.c`
   * in
   * {{{
   *   SELECT EXISTS (SELECT 1 FROM t AS t2 WHERE l.c = t2.c) FROM t, LATERAL (SELECT c FROM t) AS l
   * }}}
   * Otherwise the subqueries that the enclosing query resolves after the LATERAL subquery see the
   * original expression IDs, as an EXISTS directly on the join sees the read with the expression
   * IDs of the relation in the fixed-point Analyzer if the left side is
   * `(SELECT c AS d FROM t) AS x`, though not every such subquery does there, e.g. one above a
   * filter on `l.c`.
   */
  def originalExpressionId(exprId: ExprId): ExprId =
    originalExpressionIds.getOrDefault(exprId, exprId)

  /**
   * Returns whether an attribute of `output` has the same original expression ID as an attribute
   * of `otherOutput`, see [[originalExpressionId]].
   */
  def haveCommonOriginalExpressionId(
      output: Seq[Attribute],
      otherOutput: Seq[Attribute]): Boolean = {
    val originalExprIds = output.map(attribute => originalExpressionId(attribute.exprId)).toSet
    otherOutput.exists { attribute =>
      originalExprIds.contains(originalExpressionId(attribute.exprId))
    }
  }

  /**
   * Drops the original expression IDs that the subqueries of the current subquery left to drop
   * before it pads its comparisons, see [[endReads]].
   */
  def dropDeferredOriginalExpressionIds(): Unit =
    dropDeferredOriginalExpressionIds(mappingStack.peek().reads)

  /**
   * Runs `body`, which resolves a view body, with reads of its own, which judge whether a read in
   * the view body is the first read of a relation in it, see [[originalExpressionId]]. The
   * fixed-point Analyzer analyzes a view body on its own, so its first read of a relation keeps
   * the expression IDs of the relation, e.g. the read of `t` in a view body
   * `SELECT EXISTS (SELECT 1 FROM t AS t2 WHERE t.c = t2.c) AS e FROM t` that `SELECT e FROM t, v`
   * reads. When `body` ends, its reads become reads of the enclosing query or subquery, so a later
   * read of the same relation there is not the first one, and its reads of the relations that the
   * enclosing query or subquery has already read lose their original expression IDs, as if the
   * view body shared the reads of the enclosing query, see [[endReads]].
   */
  def withViewBodyReads[T](body: => T): T = {
    val enclosingReads = mappingStack.peek().reads
    val viewBodyReads = new ExpressionIdAssigner.Reads
    setCurrentReads(viewBodyReads)
    try {
      body
    } finally {
      setCurrentReads(enclosingReads)
      endReads(
        reads = viewBodyReads,
        enclosingReads = enclosingReads,
        dropRereadsAtOnce = true,
        joinEnclosingReads = true
      )
    }
  }

  /**
   * Registers that the current query, subquery or view body reads the persistent view
   * `viewIdentifier` with `output`. If the read is not the first read of the view in the query,
   * but the first in its query, subquery or view body, it records the expression IDs of the
   * output of the first read as the original expression IDs of `output`, see
   * [[originalExpressionId]]. The fixed-point Analyzer gives every read of a persistent view in a
   * query the plan of the first read from its relation cache, whose output keeps its expression
   * IDs, so `v.c` and `w.c` in `SELECT EXISTS (SELECT 1 FROM v AS w WHERE v.c = w.c) FROM v` are
   * the same attribute there while it resolves the subquery.
   */
  def registerViewRead(viewIdentifier: TableIdentifier, output: Seq[Attribute]): Unit = {
    val reads = mappingStack.peek().reads
    val viewOutputIds =
      firstViewReadOutputIds.computeIfAbsent(viewIdentifier, _ => output.map(_.exprId))
    if (viewOutputIds.length == output.length) {
      val isFirstRead = !viewOutputIds.exists(reads.readExpressionIds.contains)
      output.zip(viewOutputIds).foreach {
        case (attribute, viewOutputId) =>
          reads.readExpressionIds.add(viewOutputId)
          if (isFirstRead && attribute.exprId != viewOutputId) {
            recordOriginalExpressionId(reads, attribute.exprId, viewOutputId)
          }
      }
    }
  }

  /**
   * Insert the subquery expression id to the current mapping.
   * Some optimization rules rely on subquery expression ids such as [[mergeScalarSubqueries]].
   * And some subquery expression id may be referenced in other operators. (e.g.: [[Exists]]
   * subquery expression id may be referenced as an attribute reference in [[Filter]] condition).
   * It is important to avoid duplicated subquery expression ids and add the (oldId -> newId) into
   * the current mapping to make sure later references is correct if the subquery expression id is
   * reassigned.
   *
   * There are also cases where the same subquery expression can appear again in the same operator
   * instead of being referenced as an [[AttributeReference]] in the latter usage. For example,
   * consider the following query:
   * {{{
   *  select country,
   *   (select count(*) from data) as cnt,
   *   count(id) as cnt_id from data group by all
   * }}}
   * The logical plan for it is:
   * {{{
   * Aggregate [country#30, scalar-subquery#27 []],
   *    [country#30, scalar-subquery#27 [] AS cnt#28L, count(1) AS cnt_id#29L]
   *  :- Aggregate [count(1) AS count(1)#52L]
   *  :  +- Project
   *  :     +- LocalRelation [country#40, city#41, name#42, id#43, power#44]
   *  +- Aggregate [count(1) AS count(1)#52L]
   *     +- Project
   *        +- LocalRelation [country#53, city#54, name#55, id#56, power#57]
   * +- Project [country#30]
   *   +- LocalRelation [country#30, city#31, name#32, id#33, power#34]
   * }}}
   * In this case, we reassign all the attributes within the subquery plan together with the
   * subquery expression itself to avoid duplicate expression ids.
   */
  def mapSubqueryExpression[SubqueryExpressionType <: SubqueryExpression](
      subquery: SubqueryExpression,
      alwaysUpdateExpressionId: Boolean = false): SubqueryExpressionType = {
    if (mappingStack.peek().mapping.isEmpty) {
      throw SparkException.internalError(
        s"""Expression ID mapping doesn't exist. Please first call
           |createMappingForLeafOperator(...) for leaf nodes or
           |createMappingFromChildMappings(...) for multi-child nodes.
           |Original expression: $subquery""".stripMargin
      )
    }

    val currentMapping = mappingStack.peek().mapping.get

    val newSubquery = currentMapping.get(subquery.exprId) match {
      case null =>
        if (globalExpressionIds.contains(subquery.exprId) ||
          alwaysUpdateExpressionId) {
          val newSubquery = newSubqueryInstance(subquery)
          currentMapping.put(subquery.exprId, newSubquery.exprId)
          currentMapping.put(newSubquery.exprId, newSubquery.exprId)
          globalExpressionIds.add(newSubquery.exprId)
          newSubquery
        } else {
          currentMapping.put(subquery.exprId, subquery.exprId)
          globalExpressionIds.add(subquery.exprId)
          subquery
        }
      case mappedExpressionId =>
        val newSubquery = newSubqueryInstance(subquery)
        currentMapping.put(subquery.exprId, newSubquery.exprId)
        currentMapping.put(newSubquery.exprId, newSubquery.exprId)
        globalExpressionIds.add(newSubquery.exprId)
        newSubquery
    }

    newSubquery.asInstanceOf[SubqueryExpressionType]
  }

  /**
   * Assign a correct ID to the given [[originalAttribute]] and return a new instance of that
   * expression, or return a corresponding new instance of the same attribute, that was previously
   * reallocated and is present in the current [[mappingStack]] entry or the outer mapping.
   *
   * This function is used when reassigning expression IDs in optimized plans, where the
   * originalAttribute can be either from the current mapping or from the outer mapping.
   */
  def mapExpressionOrOuterReference(
      originalAttribute: AttributeReference): AttributeReference = {
    if (mappingStack.peek().mapping.isEmpty) {
      throw SparkException.internalError(
        s"""Expression ID mapping doesn't exist. Please first call
           |createMappingForLeafOperator(...) for leaf nodes or
           |createMappingFromChildMappings(...) for multi-child nodes.
           |Original expression: $originalAttribute""".stripMargin
      )
    }

    val currentMapping = mappingStack.peek().mapping.get

    currentMapping.get(originalAttribute.exprId) match {
      case null =>
        // Try to map from the outer mapping. If no outer mapping exists or
        // no mapped expression id is found, internal errors are thrown.
        mapOuterReference(originalAttribute, ignoreAbsent = false)
      case mappedExpressionId =>
        originalAttribute.withExprId(mappedExpressionId)
    }
  }

  private def setCurrentMapping(mapping: ExpressionIdAssigner.Mapping): Unit = {
    val currentEntry = mappingStack.pop()
    mappingStack.push(currentEntry.copy(mapping = Some(mapping)))
  }

  private def newSubqueryInstance(subquery: SubqueryExpression): SubqueryExpression = {
    val newExprId = NamedExpression.newExprId
    subquery match {
      case s: ScalarSubquery => s.copy(exprId = newExprId)
      case e: Exists => e.copy(exprId = newExprId)
      case l: ListQuery => l.copy(exprId = newExprId)
      case other =>
        throw SparkException.internalError(
          s"Unsupported SubqueryExpression type: ${other.getClass.getSimpleName}")
    }
  }

  private def newAliasInstance(alias: Alias): Alias = {
    val newAlias = withOrigin(alias.origin) {
      alias.newInstance().asInstanceOf[Alias]
    }
    newAlias.copyTagsFrom(alias)
    newAlias
  }

  private def registerLeafOperatorAttribute(leafOperator: LeafNode, attribute: Attribute): Unit = {
    globalExpressionIds.add(attribute.exprId)
    if (leafOperator.isInstanceOf[CTERelationRef]) {
      cteRelationRefOutputIds.add(attribute.exprId)
    }
  }

  /**
   * Registers that the current query, subquery or view body reads `oldAttribute` as
   * `newAttribute`, and records the original expression ID of `newAttribute` if it is the first
   * read of it there, see [[originalExpressionId]].
   */
  private def registerReadAttribute(
      newAttribute: Attribute,
      oldAttribute: Attribute,
      isFirstRead: Boolean): Unit = {
    val reads = mappingStack.peek().reads
    reads.readExpressionIds.add(oldAttribute.exprId)
    if (isFirstRead && newAttribute.exprId != oldAttribute.exprId) {
      recordOriginalExpressionId(reads, newAttribute.exprId, oldAttribute.exprId)
    }
  }

  private def recordOriginalExpressionId(
      reads: ExpressionIdAssigner.Reads,
      exprId: ExprId,
      originalExprId: ExprId): Unit = {
    originalExpressionIds.put(exprId, originalExprId)
    reads.originalExpressionIds.put(exprId, originalExprId)
  }

  /**
   * Ends `reads`, the reads of a subquery or a view body, whose enclosing query or subquery has
   * `enclosingReads`, see [[originalExpressionId]]. The comparisons in the subquery or the view
   * body are padded by now, so the original expression IDs of its reads only matter to the
   * comparisons with its output. It drops those that its subqueries left to drop, and those that
   * `reads` recorded for a read of a relation or a view that `enclosingReads` has already read:
   * at once if `dropRereadsAtOnce`, or else before the enclosing subquery pads its comparisons,
   * see [[dropDeferredOriginalExpressionIds]]. If `joinEnclosingReads`, as for a view body, the
   * reads become reads of the enclosing query or subquery too, with the original expression IDs
   * that are not dropped. The reads of a subquery do not.
   */
  private def endReads(
      reads: ExpressionIdAssigner.Reads,
      enclosingReads: ExpressionIdAssigner.Reads,
      dropRereadsAtOnce: Boolean,
      joinEnclosingReads: Boolean): Unit = {
    dropDeferredOriginalExpressionIds(reads)
    reads.originalExpressionIds.forEach { (exprId, originalExprId) =>
      if (enclosingReads.readExpressionIds.contains(originalExprId)) {
        if (dropRereadsAtOnce) {
          originalExpressionIds.remove(exprId)
        } else {
          enclosingReads.deferredDrops.add(exprId)
        }
      } else if (joinEnclosingReads) {
        enclosingReads.originalExpressionIds.put(exprId, originalExprId)
      }
    }
    if (joinEnclosingReads) {
      enclosingReads.readExpressionIds.addAll(reads.readExpressionIds)
    }
  }

  private def dropDeferredOriginalExpressionIds(reads: ExpressionIdAssigner.Reads): Unit = {
    reads.deferredDrops.forEach(exprId => originalExpressionIds.remove(exprId))
    reads.deferredDrops.clear()
  }

  private def setCurrentReads(reads: ExpressionIdAssigner.Reads): Unit = {
    val currentEntry = mappingStack.pop()
    mappingStack.push(currentEntry.copy(reads = reads))
  }

  /**
   * Update `newMapping` with the `oldId -> remappedId` mapping, based on the principles described
   * in [[createMappingFromChildMappings]]:
   * 1. If no mapping from `oldId` exists, we create it
   * 2. If the mapping from `oldId` already exists but is not present in `newOutputIds`, we
   *   deprioritize old mapping in favor of new one
   * 3. If the mapping from `oldId` already exists and is present in `newOutputIds` and the new
   *   mapping is the identity one, we deprioritize old mapping in favor of new one
   * 4. Otherwise we keep the existing mapping
   */
  private def updateNewMapping(
      newMapping: ExpressionIdAssigner.Mapping,
      oldId: ExprId,
      remappedId: ExprId,
      newOutputIds: Set[ExprId]): Unit = {
    newMapping.get(oldId) match {
      case null =>
        newMapping.put(oldId, remappedId)

      case knownRemappedId if !newOutputIds.contains(knownRemappedId) =>
        newMapping.put(oldId, remappedId)

      case knownRemappedId if newOutputIds.contains(remappedId) && remappedId == oldId =>
        newMapping.put(oldId, remappedId)

      case _ =>
    }
  }

  /**
   * Return current `mapping`, which will be treated as outer mapping in the new subquery scope.
   */
  private def mergeCurrentAndOuterMappings(
      outerMapping: Option[ExpressionIdAssigner.Mapping],
      currentMapping: Option[ExpressionIdAssigner.Mapping]
  ): Option[ExpressionIdAssigner.Mapping] = {
    currentMapping.map(new ExpressionIdAssigner.Mapping(_))
  }
}

object ExpressionIdAssigner {
  type Mapping = HashMap[ExprId, ExprId]

  /**
   * `reads` are the reads of the current query, subquery or view body, and `isSubqueryRoot` is
   * whether the entry is the one that started them for a subquery, see
   * [[ExpressionIdAssigner.pushMapping]] and [[ExpressionIdAssigner.originalExpressionId]].
   */
  case class StackEntry(
      mapping: Option[Mapping] = None,
      outerMapping: Option[Mapping] = None,
      childMappings: ArrayDeque[Mapping] = new ArrayDeque[Mapping],
      reads: Reads = new Reads,
      isSubqueryRoot: Boolean = false)

  /**
   * The reads of the relations and persistent views that a query, a subquery or a view body
   * names. `readExpressionIds` holds the expression IDs that their output had before it got new
   * ones, or that the output of the first read of a view in the query has,
   * `originalExpressionIds` the original expression IDs that they recorded, and `deferredDrops`
   * the expression IDs whose original expression IDs the subqueries of the query or subquery left
   * to drop before it pads its comparisons, see [[ExpressionIdAssigner.originalExpressionId]].
   */
  class Reads {
    val readExpressionIds = new HashSet[ExprId]
    val originalExpressionIds = new HashMap[ExprId, ExprId]
    val deferredDrops = new HashSet[ExprId]
  }

  type Stack = ArrayDeque[StackEntry]

  /**
   * Assert that `outputs` don't have conflicting expression IDs.
   */
  def assertOutputsHaveNoConflictingExpressionIds(outputs: Seq[Seq[Attribute]]): Unit = {
    if (doOutputsHaveConflictingExpressionIds(outputs)) {
      throw SparkException.internalError(s"Conflicting expression IDs in child outputs: $outputs")
    }
  }

  /**
   * Check whether `outputs` have conflicting expression IDs. This is only relevant for child
   * outputs of multi-child operators. Conflicting attributes are only checked between different
   * child branches, since one branch may output the same attribute multiple times. Hence, we use
   * only distinct expression IDs from each output.
   *
   * {{{
   * -- This is OK, one operator branch outputs its attribute multiple times
   * SELECT col1, col1 FROM t1;
   * }}}
   *
   * {{{
   * -- If both children of this [[Union]] operator output `col1` with the same expression ID,
   * -- the analyzer is broken.
   * SELECT col1 FROM t1
   * UNION ALL
   * SELECT col1 FROM t1
   * ;
   * }}}
   *
   * One edge case is [[WithCTE]] - we don't have to check conflicts between [[CTERelationDef]]s and
   * the plan itself.
   */
  def doOutputsHaveConflictingExpressionIds(outputs: Seq[Seq[Attribute]]): Boolean = {
    outputs.length > 1 && {
      val expressionIds = new HashSet[ExprId]

      outputs.exists { output =>
        val outputExpressionIds = new HashSet[ExprId]

        val hasConflicting = output.exists { attribute =>
          outputExpressionIds.add(attribute.exprId)
          expressionIds.contains(attribute.exprId)
        }

        if (!hasConflicting) {
          expressionIds.addAll(outputExpressionIds)
        }

        hasConflicting
      }
    }
  }
}
