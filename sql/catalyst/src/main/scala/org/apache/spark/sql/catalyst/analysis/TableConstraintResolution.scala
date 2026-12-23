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
package org.apache.spark.sql.catalyst.analysis

import scala.collection.mutable

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, Cast, CheckInvariant, EqualNullSafe, EqualTo, Expression, If, Literal, V2ExpressionUtils}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan, ReplaceData, RowLevelWrite, V2WriteCommand, WriteDelta}
import org.apache.spark.sql.catalyst.trees.TreePattern.LAMBDA_VARIABLE
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, GeneratedColumn, StoredExpressionText}
import org.apache.spark.sql.catalyst.util.RowDeltaUtils.{COPY_OPERATION, DELETE_OPERATION, OPERATION_COLUMN}
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.connector.catalog.constraints.Check
import org.apache.spark.sql.connector.write.RowLevelOperation
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.internal.SQLConf

/** Builds check and generated-column invariants for a write to a resolved V2 table. */
private[sql] class TableConstraintResolution(
    catalogManager: => CatalogManager,
    analyze: LogicalPlan => LogicalPlan,
    sessionLocalTimeZone: => String) {

  /** Adds invariants after the query output has been aligned with the target table. */
  def resolveTableConstraints(
      v2Write: V2WriteCommand,
      r: DataSourceV2Relation): V2WriteCommand = {
    val tableCheckInvariants =
      if (r.table.constraints != null && r.table.constraints.nonEmpty) {
        val input = CharVarcharUtils.withCharVarcharTypes(v2Write.query.output, r.table.columns())
        // Check constraint is the only enforced constraint for DSV2 tables.
        r.table.constraints.collect {
          case c: Check => buildCheckInvariant(c, input)
        }.toSeq
      } else {
        Seq.empty
      }
    val genColInvariants = buildGeneratedColumnConstraints(r, v2Write)
    val allInvariants = tableCheckInvariants ++ genColInvariants
    // Combine the check invariants into a single expression using conjunctive AND.
    allInvariants.reduceOption(And).fold(v2Write)(
      condition => v2Write.withNewQuery(Filter(condition, v2Write.query)))
  }

  private def buildCheckInvariant(c: Check, input: Seq[Attribute]): Expression = {
    // TODO: A CHECK constraint added before Spark 4.4 on decimals whose common type needs more
    // than 38 digits stored the rounding cast comparison as its predicate, so it keeps enforcing
    // that comparison. Comparing it exactly needs the constraint to be stored again.
    Option(c.predicate()).flatMap(V2ExpressionUtils.toCatalyst) match {
      case Some(expr) => resolveCondition(toCheckInvariant(c, expr), input)
      case None if SQLConf.get.getConf(SQLConf.USE_CURRENT_SQL_CONFIGS_FOR_CHECK_CONSTRAINT) =>
        resolveCondition(toCheckInvariant(c, parseCondition(c)), input)
      case None => readCheckInvariant(c, input)
    }
  }

  private def resolveCondition(condition: Expression, input: Seq[Attribute]): Expression =
    analyze(Filter(condition, LocalRelation(input))).asInstanceOf[Filter].condition

  private def toCheckInvariant(c: Check, unresolvedExpr: Expression): CheckInvariant = {
    val columnExtractors = mutable.Map[String, Expression]()
    buildColumnExtractors(unresolvedExpr, columnExtractors)
    CheckInvariant(unresolvedExpr, columnExtractors.toSeq, c.name, c.predicateSql)
  }

  /**
   * Reads a CHECK condition from its text, independently of the settings of the writer. Only the
   * condition is analyzed under the fixed settings, and the query of the write is not analyzed
   * again. The result is resolved against attributes with the same expression IDs as the output of
   * the query, so it can go to the [[Filter]] above the query as it is.
   */
  private def readCheckInvariant(c: Check, input: Seq[Attribute]): Expression = {
    try {
      val analyzed = SQLConf.withExistingConf(StoredExpressionText.fixedConf(SQLConf.get)) {
        analyze(Filter(toCheckInvariant(c, parseCondition(c)), LocalRelation(input)))
      }
      // Check under the session's representation settings, as `analyzeStrict` does.
      SimpleAnalyzer.checkAnalysis(analyzed)
      analyzed.asInstanceOf[Filter].condition
    } catch {
      case e: AnalysisException =>
        throw QueryCompilationErrors.unresolvableCheckConstraintError(c.name, c.predicateSql, e)
    }
  }

  private def parseCondition(c: Check): Expression =
    StoredExpressionFunctions.qualifyBuiltinFunctions(
      catalogManager.v1SessionCatalog.parser.parseExpression(c.predicateSql))

  /**
   * Validates generated values against their generation expressions. For INSERT,
   * WriteOutputResolution marks auto-filled columns so their checks can be skipped. UPDATE and
   * MERGE validate every generated column in updated or inserted rows, including computed values.
   * DELETE, delta delete records and unchanged rows copied by group-based writes are exempt.
   */
  private def buildGeneratedColumnConstraints(
      r: DataSourceV2Relation,
      v2Write: V2WriteCommand): Seq[Expression] = {
    val generationExpressions = GeneratedColumn.expressionReaders(r)
    if (generationExpressions.isEmpty) {
      return Seq.empty
    }

    // A DELETE writes no new generated value, so the rows it carries have nothing to check.
    v2Write match {
      case w: RowLevelWrite if w.operation.command() == RowLevelOperation.Command.DELETE =>
        return Seq.empty
      case _ =>
    }

    val resolver = catalogManager.v1SessionCatalog.conf.resolver
    val autoFilledGenCols = r.output
      .filter(GeneratedColumn.isAutoFilledGeneratedColumn)
      .map(_.name)
      .toSet

    // Use V2 columns from the table to access both V2 expressions and SQL strings.
    r.table.columns().flatMap { col =>
      generationExpressions.get(col.name)
        .filter(_ => !autoFilledGenCols.exists(n => resolver(n, col.name)))
        .map { reader =>
          val catalystExpr = reader.toCatalyst()
          val colRef = UnresolvedAttribute.quoted(col.name)
          val columnExtractors = Seq(col.name -> colRef)
          val genExprSql = reader.sql
          // Compare with the value an auto-fill stores, which store assignment casts to the column
          // type. Otherwise, the comparison can cast the provided value to the expression type.
          val colType = CharVarcharUtils.replaceCharVarcharWithString(col.dataType())
          def check(expr: Expression): Expression = CheckInvariant(
            EqualNullSafe(
              colRef, Cast(expr, colType, Option(sessionLocalTimeZone), ansiEnabled = true)),
            columnExtractors,
            "Generated Column",
            s"${col.name} <=> $genExprSql")
          // Analyze the check under the settings an auto-filled value is analyzed under, so that a
          // row Spark auto-filled passes it when a later write carries it.
          val invariant = reader.analyze(
            check(catalystExpr),
            check(reader.toCatalyst(StoredExpressionText.parseWithSessionAnsi)),
            v2Write.query.output,
            analyze)
          v2Write match {
            // MERGE and split UPDATE deltas also contain deletes, whose row values may be null.
            case _: WriteDelta =>
              val isDelete = EqualTo(
                UnresolvedAttribute.quoted(OPERATION_COLUMN), Literal(DELETE_OPERATION))
              If(isDelete, Literal.TrueLiteral, invariant)
            case _: ReplaceData =>
              val isCopy = EqualTo(
                UnresolvedAttribute.quoted(OPERATION_COLUMN), Literal(COPY_OPERATION))
              If(isCopy, Literal.TrueLiteral, invariant)
            case _ => invariant
          }
        }
    }.toSeq
  }

  private def buildColumnExtractors(
      expr: Expression,
      columnExtractors: mutable.Map[String, Expression]): Unit = {
    expr match {
      // An extraction that refers to a lambda variable, such as `x[0]` in
      // `forall(a, x -> x[0] > 0)`, cannot be an extractor: the lambda variable does not resolve
      // outside its lambda function.
      case u: UnresolvedExtractValue if !u.containsPattern(LAMBDA_VARIABLE) =>
        // When extracting a value from a Map or Array type, we display only the specific extracted
        // value rather than the entire Map or Array structure for clarity and readability.
        columnExtractors(u.sql) = u
      case u: UnresolvedAttribute =>
        columnExtractors(u.name) = u
      case other =>
        other.children.foreach(buildColumnExtractors(_, columnExtractors))
    }
  }
}
