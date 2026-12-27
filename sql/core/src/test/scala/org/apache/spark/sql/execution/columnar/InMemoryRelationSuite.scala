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

package org.apache.spark.sql.execution.columnar

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.SparkFunSuite
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Ascending, Attribute, AttributeSet, SortOrder}
import org.apache.spark.sql.catalyst.plans.logical.Offset
import org.apache.spark.sql.execution.{LeafExecNode, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.functions.expr
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSessionBase
import org.apache.spark.storage.StorageLevel
import org.apache.spark.util.Utils

class InMemoryRelationSuite extends SparkFunSuite
  with SharedSparkSessionBase with AdaptiveSparkPlanHelper {

  test("SPARK-46779: InMemoryRelations with the same cached plan are semantically equivalent") {
    val d = spark.range(1)
    val r1 = InMemoryRelation(StorageLevel.MEMORY_ONLY, d.queryExecution, None)
    val r2 = r1.withOutput(r1.output.map(_.newInstance()))
    assert(r1.sameResult(r2))
  }

  test("SPARK-59009: newInstance() re-maps outputOrdering onto the new attributes") {
    val d = spark.range(10).selectExpr("id", "id % 3 AS k").orderBy("k", "id")
    val r1 = InMemoryRelation(StorageLevel.MEMORY_ONLY, d.queryExecution, None)
    assert(r1.outputOrdering.nonEmpty)

    val r2 = r1.newInstance()
    assert(r2.output.map(_.exprId) != r1.output.map(_.exprId))
    // The ordering must be re-mapped onto the new attributes, not left referencing the old ones.
    assert(r2.outputOrdering.nonEmpty)
    assert(AttributeSet(r2.outputOrdering.flatMap(_.references)).subsetOf(AttributeSet(r2.output)))
    // `sameResult` is what CacheManager lookups and exchange reuse rely on. It goes through
    // `doCanonicalize`, which re-maps `outputOrdering` through `output`, so a stale ordering
    // throws here rather than merely producing an unequal plan.
    assert(r1.sameResult(r2))
  }

  test("partitionLayout of a cached plan") {
    val input = spark.range(0, 20, 1, 4).selectExpr("id % 5 AS a", "id AS b")
    def holdsAcross(r: InMemoryRelation): Boolean =
      Offset.holdsAcross(r.outputOrdering, r.partitionLayout)
    // The column names of each range key of `r` (a key can have several), and whether exact.
    def rangeKeys(r: InMemoryRelation): Option[(Seq[Set[String]], Boolean)] =
      r.partitionLayout.collect { case Offset.RangeKeys(keys, exact) =>
        (keys.map(_.children.flatMap(_.references.map(_.name)).toSet), exact)
      }
    def relation(df: DataFrame): InMemoryRelation =
      InMemoryRelation(StorageLevel.MEMORY_ONLY, df.queryExecution, None)
    Seq(true, false).foreach { aqe =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe.toString) {
        // From the optimized plan, as with AQE the cached physical plan reports no partitioning. A
        // global sort can keep rows range partitioned by longer keys, so its keys are not exact.
        val sorted = relation(input.orderBy("a"))
        assert(rangeKeys(sorted).contains((Seq(Set("a")), false)) && holdsAcross(sorted))
        // The range keys of a copy refer to its output, as its ordering does.
        Seq(sorted.newInstance(), sorted.withOutput(sorted.output.map(_.newInstance())),
          sorted.clone(), sorted.canonicalized,
          sorted.makeCopy(sorted.productIterator.map(_.asInstanceOf[AnyRef]).toArray)
        ).map(_.asInstanceOf[InMemoryRelation]).foreach { copy =>
          assert(copy.partitionLayout.contains(Offset.RangeKeys(copy.outputOrdering, false)) &&
            holdsAcross(copy), copy)
        }
        assert(sorted.sameResult(sorted.newInstance()))
        // Sorted within each partition only, by a column that is not the range key.
        val local = relation(input.sortWithinPartitions("a"))
        assert(local.outputOrdering.nonEmpty &&
          rangeKeys(local).contains((Seq(Set("b")), true)) && !holdsAcross(local))
        // A local sort that extends the key of a range, which a Project outputs also as `x`.
        val extended = relation(spark.range(0, 20, 1, 4)
          .selectExpr("id", "id AS x", "id % 3 AS p").sortWithinPartitions("id", "p"))
        assert(rangeKeys(extended).contains((Seq(Set("id", "x")), true)) &&
          holdsAcross(extended), extended)
        // A Project that drops the later range key keeps the earlier one, which is not exact.
        val dropped = relation(spark.range(0, 20, 1, 4).selectExpr("id % 2 AS a", "id AS b",
          "-id AS c").repartitionByRange(4, expr("a"), expr("b")).sortWithinPartitions("a", "b")
          .select("a", "c"))
        assert(rangeKeys(dropped).contains((Seq(Set("a")), false)) && holdsAcross(dropped))
        assert(!Offset.holdsAcross(dropped.outputOrdering :+ SortOrder(dropped.output(1),
          Ascending), dropped.partitionLayout))
        // A range repartition records no ordering, and one partition has any ordering.
        val unordered = relation(input.repartitionByRange(4, expr("a")))
        assert(unordered.outputOrdering.isEmpty &&
          rangeKeys(unordered).contains((Seq(Set("a")), true)))
        assert(relation(input.coalesce(1)).partitionLayout.contains(Offset.OnePartition))
        // Dataset.cache plans the cached query in a session with some configs off, and so does the
        // CacheManager when it rebuilds the entry, as after a write to the data that it reads.
        Seq(input.orderBy("a") -> true, input.sortWithinPartitions("a") -> false).foreach {
          case (df, holds) =>
            val cached = df.cache()
            try {
              val r = cached.queryExecution.withCachedData
                .collectFirst { case r: InMemoryRelation => r }.get
              assert(r.outputOrdering.nonEmpty && r.partitionLayout.nonEmpty &&
                holdsAcross(r) == holds, r)
              val cacheManager = spark.sharedState.cacheManager
              cacheManager.recacheByPlan(spark, cached.logicalPlan)
              val rebuilt = cacheManager.lookupCachedData(cached).get.cachedRepresentation
              assert((rebuilt.cacheBuilder ne r.cacheBuilder) &&
                rangeKeys(rebuilt) == rangeKeys(r) && holdsAcross(rebuilt) == holds, rebuilt)
            } finally cached.unpersist(blocking = true)
        }
      }
    }
  }

  test("SPARK-59024: plan id cached name for anonymous cached tables") {
    val d = spark.range(1)
    withSQLConf(SQLConf.DATAFRAME_CACHE_PLAN_ID_NAME_ENABLED.key -> "true") {
      val r1 = InMemoryRelation(StorageLevel.MEMORY_ONLY, d.queryExecution, None)
      // Caches of the same physical plan instance share the plan id.
      val r1Again = InMemoryRelation(StorageLevel.MEMORY_ONLY, d.queryExecution, None)
      val r2 = InMemoryRelation(StorageLevel.MEMORY_ONLY, spark.range(2).queryExecution, None)
      assert(r1.cacheBuilder.cachedName.matches("CachedRDD \\(plan_id=\\d+\\)"))
      assert(r1Again.cacheBuilder.cachedName == r1.cacheBuilder.cachedName)
      assert(r1.cacheBuilder.cachedName != r2.cacheBuilder.cachedName)
      // Named tables keep the usual name.
      val r3 = InMemoryRelation(StorageLevel.MEMORY_ONLY, d.queryExecution, Some("t1"))
      assert(r3.cacheBuilder.cachedName == "In-memory table t1")
    }
    // When disabled, the cached name keeps the abbreviated plan tree string.
    withSQLConf(SQLConf.DATAFRAME_CACHE_PLAN_ID_NAME_ENABLED.key -> "false") {
      val r4 = InMemoryRelation(StorageLevel.MEMORY_ONLY, d.queryExecution, None)
      assert(r4.cacheBuilder.cachedName ==
        Utils.abbreviate(r4.cacheBuilder.cachedPlan.toString, 1024))
    }
  }

  test("SPARK-59024: anonymous cached name is not rendered before materialization") {
    val plan = ToStringCountingPlan()
    val relation = InMemoryRelation(new DefaultCachedBatchSerializer, StorageLevel.MEMORY_ONLY,
      plan, None, spark.range(1).queryExecution.optimizedPlan)
    assert(plan.toStringCount == 0)
    // Forcing the name renders the tree string exactly once.
    relation.cacheBuilder.cachedName
    assert(plan.toStringCount == 1)
  }

  test("SPARK-47177: Cached SQL plan do not display final AQE plan in explain string") {
    def findIMRInnerChild(p: SparkPlan): SparkPlan = {
      val tableCache = find(p) {
        case _: InMemoryTableScanExec => true
        case _ => false
      }
      assert(tableCache.isDefined)
      tableCache.get.asInstanceOf[InMemoryTableScanExec].relation.innerChildren.head
    }

    val d1 = spark.range(1).withColumn("key", expr("id % 100"))
      .groupBy("key").agg(Map("key" -> "count"))
    val cached_d2 = d1.cache()
    val df = cached_d2.withColumn("key2", expr("key % 10"))
      .groupBy("key2").agg(Map("key2" -> "count"))

    assert(findIMRInnerChild(df.queryExecution.executedPlan).treeString
      .contains("AdaptiveSparkPlan isFinalPlan=false"))
    df.collect()
    assert(findIMRInnerChild(df.queryExecution.executedPlan).treeString
      .contains("AdaptiveSparkPlan isFinalPlan=true"))
  }
}

case class ToStringCountingPlan() extends LeafExecNode {
  private val _toStringCount = new AtomicInteger(0)

  def toStringCount: Int = _toStringCount.get()

  override def output: Seq[Attribute] = Seq.empty

  override protected def doExecute(): RDD[InternalRow] =
    throw new UnsupportedOperationException

  override def toString: String = {
    _toStringCount.incrementAndGet()
    "ToStringCountingPlan"
  }
}
