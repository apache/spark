package org.apache.spark.sql.util

// pulls in spark's sql entry points
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.classic

// catalyst logical nodes
import org.apache.spark.sql.catalyst.expressions.{Attribute, EqualTo}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Join, LogicalPlan}

// physical execution nodes 
import org.apache.spark.sql.execution.{InputAdapter, QueryExecution, SparkPlan, WholeStageCodegenExec}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AdaptiveSparkPlanHelper, QueryStageExec}
import org.apache.spark.sql.execution.aggregate.BaseAggregateExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.BaseJoinExec

/** Captures a detected fan-out event for the Driver-side rewriter. */
case class FanoutReport(
    fannedOutSide: String,     // "LEFT" or "RIGHT" join input that was duplicated (which side has less is the fannout side)
    joinRows: Long,            // Output row count of the physical join
    childRows: Long,           // Output row count of the duplicated join input
    optimizedPlan: LogicalPlan // Logical plan with WHERE filters already pushed below the join
)

/**
 * [ Join ]          <-- Produces `joinRows` (e.g., 50,000 rows)
 *       /    \
 *    /      \
 * [Left Child] [Right Child]  <-- One of these produced `childRows` (e.g., 1,000 rows)
 *
 */

/**
 * Post-execution listener that inspects SparkPlan SQLMetrics to detect one-to-many
 * join fan-outs affecting aggregate functions without running extra COUNT queries.
 *
 * Runs on the driver after the physical plan has already finished executing
 */
class FanoutDetectorListener extends QueryExecutionListener with AdaptiveSparkPlanHelper {
  // option: a value that might or might not exist
  @volatile var lastFanout: Option[FanoutReport] = None // Cross-thread result holder

  /** Unwraps AQE stages, codegen, and exchanges to extract the actual row count metric. */
  def effectiveOutputRows(plan: SparkPlan): Long = plan match {
    case a: AdaptiveSparkPlanExec => effectiveOutputRows(a.executedPlan)
    case q: QueryStageExec        => effectiveOutputRows(q.plan) // sub stage of an AQE plan

    // spark fuses multiple physical nodes into one (WholeStageCodegenExec) and uses InputAdapter to feed data into it
    case w: WholeStageCodegenExec => effectiveOutputRows(w.child)
    case i: InputAdapter          => effectiveOutputRows(i.child)
    case s: ShuffleExchangeExec   =>
      s.metrics.get("shuffleRecordsWritten").map(_.value)
        .orElse(Some(effectiveOutputRows(s.child))).getOrElse(-1L)
    case other =>
      other.metrics.get("numOutputRows").map(_.value).getOrElse {
        if (other.children.size == 1) effectiveOutputRows(other.children.head) else -1L
      }
  }

  /** Triggered by QueryExecution on the Driver after an action finishes. */
  //                      name ofthe action function (collect, show, count, save)
  override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = {
    val plan = qe.executedPlan // Final physical plan with populated SQLMetrics

    // Collect all column attributes referenced by aggregate functions (SUM, AVG, COUNT, etc.)
    // walks through the physical plan looking for any physical aggregation node
    val aggCols = collect(plan) { case a: BaseAggregateExec => a } // a list of every physical aggregation node
      .flatMap(_.aggregateExpressions)
      .flatMap(_.references)
      .toSet

    if (aggCols.isEmpty) return

    // Check each physical join for row expansion on the branch being aggregated
    collect(plan) { case j: BaseJoinExec => j }.foreach { join =>
      val joinRows  = effectiveOutputRows(join)
      val leftRows  = effectiveOutputRows(join.left) // how many rows entered from left table
      val rightRows = effectiveOutputRows(join.right) // how many rows entered the join from right table

      val sumsLeft  = aggCols.exists(join.left.outputSet.contains)  // True if agg uses left cols
      val sumsRight = aggCols.exists(join.right.outputSet.contains) // True if agg uses right cols

      if (sumsLeft && joinRows > leftRows && leftRows > 0) {// left-side fanout 
        // some(value): a box holding an actual fanoutReport object inside it
        lastFanout = Some(FanoutReport("LEFT", joinRows, leftRows, qe.optimizedPlan))
      } else if (sumsRight && joinRows > rightRows && rightRows > 0) {
        lastFanout = Some(FanoutReport("RIGHT", joinRows, rightRows, qe.optimizedPlan))
      }
    }
  }
  // overwrite onFailure, what spark calls if a query crahes
  override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = {} // do nothing about fanout if the query crashed
}

/** Rewrites fanned-out joins into 1:1 pre-aggregated joins and orchestrates re-execution. */
object FanoutGuard {

  /** Collapses the non-aggregated join branch to 1 row per join key via GROUP BY. */
  // walks the logical plan tree from the bottom to the top & rebuilding the tree with any changes
  def rewriteToOneToOne(plan: LogicalPlan, fannedOutSide: String): LogicalPlan = {
    plan.transformUp {
      // Some() -> not every SQL join has an ON clause
      case j @ Join(left, right, _, Some(EqualTo(lKey: Attribute, rKey: Attribute)), _) =>
        // if fannout side is left, that means the right table has dupliacted rows
        if (fannedOutSide == "LEFT") {
          val rightKey = if (right.outputSet.contains(rKey)) rKey else lKey // Right join key
          j.copy(right = Aggregate(Seq(rightKey), Seq(rightKey), right))
          //                      ^ Group by key  ^select output list
        } else {
          val leftKey = if (left.outputSet.contains(lKey)) lKey else rKey   // Left join key
          j.copy(left = Aggregate(Seq(leftKey), Seq(leftKey), left))
        }
    }
  }
/**
   * Executes a SQL query, checks post-execution SQLMetrics for a 1:N join fan-out,
   * and transparently rewrites and re-executes the plan as a 1:1 join if needed.
   *
   * @param spark    Public SparkSession (works directly with `spark` in spark-shell).
   * @param sqlText  Raw SQL query string submitted by the caller.
   * @param listener Registered FanoutDetectorListener that inspects post-execution metrics.
   * @return         Exact query result rows (either from the initial run or the 1:1 retry).
   */
  def executeWithGuard(
      spark: SparkSession,
      sqlText: String,
      listener: FanoutDetectorListener): Array[Row] = {

    //  Cast the public API SparkSession to Spark Classic's implementation so we can
    //    access sparkContext.listenerBus and classic.Dataset.ofRows(...) internally.
    val classicSpark = spark.asInstanceOf[classic.SparkSession]

    // Reset listener state so a stale report from an earlier query cannot leak into this run.
    listener.lastFanout = None

    //  Execute the user's SQL normally on Executors and materialize the Driver-side Array[Row].
    //    This action posts a SparkListenerSQLExecutionEnd event to the background LiveListenerBus.
    val initialRows = classicSpark.sql(sqlText).collect()

    // Synchronize with the asynchronous LiveListenerBus thread.
    //    Blocks until listener.onSuccess(...) finishes inspecting SQLMetrics and writing lastFanout.
    classicSpark.sparkContext.listenerBus.waitUntilEmpty()

    // Decide whether to return initialRows directly or rewrite and re-execute.
    listener.lastFanout match {
      case Some(report) =>
        // Fan-out detected: insert GROUP BY joinKey on the non-aggregated branch of optimizedPlan.
        val fixedPlan = rewriteToOneToOne(report.optimizedPlan, report.fannedOutSide)

        // Clear lastFanout before the retry so the second execution records clean state.
        listener.lastFanout = None

        // Wrap the rewritten LogicalPlan in a classic DataFrame, re-execute, and return exact rows.
        classic.Dataset.ofRows(classicSpark, fixedPlan).collect()

      case None =>
        // No fan-out detected: return initialRows immediately with zero re-execution overhead.
        initialRows
    }
  }
}
