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

package org.apache.spark.sql.catalyst.plans.logical

import org.apache.spark.{SparkException, SparkIllegalArgumentException, SparkUnsupportedOperationException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.{AnalysisContext, AssignmentUtils, BoundProcedureReference, EliminateSubqueryAliases, FieldName, NamedRelation, PartitionSpec, ProcedureReference, ResolvedBoundSQLProcedure, ResolvedIdentifier, ResolvedSQLProcedure, ResolveSchemaEvolution, TypeCheckResult, UnresolvedAttribute, UnresolvedException, UnresolvedProcedure, ViewSchemaMode}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, TypeCheckSuccess}
import org.apache.spark.sql.catalyst.catalog.{FunctionResource, RoutineLanguage}
import org.apache.spark.sql.catalyst.catalog.CatalogTypes.TablePartitionSpec
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{DescribeCommandSchema, QueryPlan}
import org.apache.spark.sql.catalyst.trees.BinaryLike
import org.apache.spark.sql.catalyst.trees.TreePattern.{CALL, DELETE_FROM_TABLE, MERGE_INTO_TABLE, REPLACE_DATA, TreePattern, UPDATE_TABLE, WRITE_DELTA}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.catalyst.util.TypeUtils.{ordinalNumber, toSQLExpr}
import org.apache.spark.sql.connector.catalog._
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.MultipartIdentifierHelper
import org.apache.spark.sql.connector.catalog.constraints.Constraint
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter
import org.apache.spark.sql.connector.expressions.{SortOrder => V2SortOrder, Transform}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.connector.write.{DeltaWrite, RowLevelOperation, RowLevelOperationTable, SupportsDelta, Write}
import org.apache.spark.sql.connector.write.RowLevelOperation.Command.{DELETE, MERGE, UPDATE}
import org.apache.spark.sql.errors.DataTypeErrors.toSQLType
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, ExtractV2Table}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, DataType, IntegerType, LongType, MapType, MetadataBuilder, StringHelper, StringType, StructType, UpCastRule}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils
import org.apache.spark.util.collection.BitSet

// For v2 DML commands, it may end up with the v1 fallback code path and need to build a DataFrame
// which is required by the DS v1 API. We need to keep the analyzed input query plan to build
// that DataFrame, instead of the optimized query plan, as building DataFrame optimizes the
// query plan again. This trait defines a `storeAnalyzedQuery` function which will be called at
// the end of analysis, and implementations should copy the input query plan into a non-child
// field so that it won't be transformed by the optimizer. `storeAnalyzedQuery` may also take
// from the analyzed plan what the command needs later, as `AddCheckConstraint` decides there
// whether to store a predicate. `NormalizePlan` calls it too, on plans in any phase.
trait KeepAnalyzedQuery extends Command {
  def storeAnalyzedQuery(): Command
}

/**
 * Trait that gathers schema evolution logic shared by V2 write commands and MERGE INTO.
 */
trait WriteWithSchemaEvolution extends LogicalPlan {
  /** The target of the write operation. */
  def table: LogicalPlan

  def withNewTable(newTable: NamedRelation): WriteWithSchemaEvolution

  /** Whether schema evolution is enabled for the write operation. */
  def withSchemaEvolution: Boolean

  /**
   * Whether the plan satisfies requirements to be able to identify schema changes, in particular
   * the table and source are resolved.
   */
  def schemaEvolutionReady: Boolean

  /**
   * The set of table changes needed to evolve the target table schema to accommodate the source
   * query schema. Returns an empty array if no changes are needed or if schema evolution is
   * disabled.
   */
  def pendingSchemaChanges: Seq[TableChange]

  /** The write privileges required by this command. */
  def writePrivileges: Set[TableWritePrivilege]

  /** Whether schema evolution is enabled for this command and supported by the table. */
  lazy val schemaEvolutionEnabled: Boolean = withSchemaEvolution && {
    table match {
      case r: DataSourceV2Relation if r.autoSchemaEvolution => true
      case _ => false
    }
  }
}

/**
 * Base trait for DataSourceV2 write commands
 */
trait V2WriteCommand
    extends UnaryCommand
    with KeepAnalyzedQuery
    with CTEInChildren
    with WriteWithSchemaEvolution {
  def table: NamedRelation
  def query: LogicalPlan
  def isByName: Boolean

  override def child: LogicalPlan = query

  // `table` is a non-child slot, so the default tree-pattern propagation in TreeNode/QueryPlan
  // does not see patterns inside it. Add `table`'s bits so that `containsPattern(...)` pruning
  // correctly reports patterns living in `table` (e.g. `PLAN_WITH_UNRESOLVED_IDENTIFIER`,
  // `PARAMETER`). Only `OverwriteByExpression` is constructed at parse time with a placeholder
  // in `table`, but applying this uniformly across all `V2WriteCommand`s keeps the invariant
  // consistent for any future analyzer-built node that lands a placeholder in the same slot.
  override protected def getDefaultTreePatternBits: BitSet = {
    val bits = super.getDefaultTreePatternBits
    bits.union(table.treePatternBits)
    bits
  }

  override lazy val resolved: Boolean = table.resolved && query.resolved && outputResolved

  def outputResolved: Boolean = {
    assert(table.resolved && query.resolved,
      "`outputResolved` can only be called when `table` and `query` are both resolved.")
    // If the table doesn't require schema match, we don't need to resolve the output columns.
    table.skipSchemaResolution ||
      (!hasPendingCharVarcharWriteCheck && areCompatible(query.output, table.output) &&
        !hasWidenedUnionVarchar(query.output))
  }

  // True when `query.output` and `table.output` already match in names, types, and nullability,
  // so `ResolveOutputRelation` only needs to run pending CHAR/VARCHAR write-side checks rather
  // than store-assignment coercion.
  private[catalyst] def isOutputSchemaCompatible: Boolean = {
    areCompatible(query.output, table.output)
  }

  // For a DataSourceV2Relation with CHAR/VARCHAR columns, WriteOutputResolution must run at least
  // once to apply write-side length checks (even when input and output column names and declared
  // types already match) and clean the raw-type metadata from `table.output`.
  private def hasPendingCharVarcharWriteCheck: Boolean = table match {
    case r: DataSourceV2Relation =>
      CharVarcharUtils.shouldApplyWriteSideLengthCheck(SQLConf.get) &&
        r.output.exists(attr => CharVarcharUtils.getRawTypeString(attr.metadata).isDefined)
    case _ => false
  }

  // A union whose declared VARCHAR type was widened trusts each SELECT's declared type to bound
  // its values, which a table or view created from a union with a STRING SELECT does not. So such
  // a write always gets the output projection and its length check, as when the types differ.
  // That also keeps the write resolved when the optimizer rebuilds the union.
  private def hasWidenedUnionVarchar(attrs: Seq[Attribute]): Boolean =
    attrs.exists(_.metadata.contains(CharVarcharUtils.UNION_FIRST_SELECT_TYPE_METADATA_KEY))

  protected def areCompatible(inAttrs: Seq[Attribute], outAttrs: Seq[Attribute]): Boolean = {
    inAttrs.size == outAttrs.size && inAttrs.zip(outAttrs).forall {
      case (inAttr, outAttr) =>
        val inType = CharVarcharUtils.getRawTypeWithNullability(inAttr).getOrElse(inAttr.dataType)
        val outType =
          CharVarcharUtils.getRawTypeWithNullability(outAttr).getOrElse(outAttr.dataType)
        // names and types must match, nullability must be compatible, also in an OBJECT, where the
        // optimizer can make an attribute NOT NULL
        inAttr.name == outAttr.name &&
          UpCastRule.onlyWidensNullability(inType, outType) &&
          (outAttr.nullable || !inAttr.nullable)
    }
  }

  override lazy val schemaEvolutionReady: Boolean = table.resolved && query.resolved

  override lazy val pendingSchemaChanges: Seq[TableChange] = {
    if (schemaEvolutionEnabled && schemaEvolutionReady) {
      ResolveSchemaEvolution.computeSupportedSchemaChanges(table, query.schema, isByName)
    } else {
      Seq.empty
    }
  }

  def withNewQuery(newQuery: LogicalPlan): V2WriteCommand
  def withNewTable(newTable: NamedRelation): V2WriteCommand
}

/** Trait for streaming write commands that participate in DSv2 transactions. */
trait V2StreamingWriteCommand extends TransactionalWrite {
  override def table: NamedRelation
  def withNewTable(newTable: NamedRelation): V2StreamingWriteCommand
}

trait V2PartitionCommand extends UnaryCommand {
  def table: LogicalPlan
  def allowPartialPartitionSpec: Boolean = false
  override def child: LogicalPlan = table
}

/**
 * Append data to an existing table.
 */
case class AppendData(
    table: NamedRelation,
    query: LogicalPlan,
    writeOptions: Map[String, String],
    isByName: Boolean,
    withSchemaEvolution: Boolean,
    write: Option[Write] = None,
    analyzedQuery: Option[LogicalPlan] = None,
    override val output: Seq[Attribute] = V2CommandOutputs.insertOutput)
  extends V2WriteCommand with TransactionalWrite {
  override val writePrivileges: Set[TableWritePrivilege] = Set(TableWritePrivilege.INSERT)
  override def withNewQuery(newQuery: LogicalPlan): AppendData = copy(query = newQuery)
  override def withNewTable(newTable: NamedRelation): AppendData = copy(table = newTable)
  override def storeAnalyzedQuery(): Command = copy(analyzedQuery = Some(query))
  override protected def withNewChildInternal(newChild: LogicalPlan): AppendData =
    copy(query = newChild)
}

object AppendData {
  def byName(
      table: NamedRelation,
      df: LogicalPlan,
      writeOptions: Map[String, String] = Map.empty,
      withSchemaEvolution: Boolean = false): AppendData = {
    new AppendData(
      table,
      df,
      writeOptions,
      isByName = true,
      withSchemaEvolution)
  }

  def byPosition(
      table: NamedRelation,
      query: LogicalPlan,
      writeOptions: Map[String, String] = Map.empty,
      withSchemaEvolution: Boolean = false): AppendData = {
    new AppendData(
      table,
      query,
      writeOptions,
      isByName = false,
      withSchemaEvolution)
  }
}

/**
 * Append data to an existing table as the result of an insert-only MERGE rewrite.
 *
 * Functionally equivalent to [[AppendData]] but distinguishes the row-level MERGE rewrite path.
 */
case class InsertOnlyMerge(
    table: NamedRelation,
    query: LogicalPlan,
    override val output: Seq[Attribute],
    write: Option[Write] = None,
    analyzedQuery: Option[LogicalPlan] = None)
  extends V2WriteCommand with TransactionalWrite {
  override val isByName: Boolean = false
  override val withSchemaEvolution: Boolean = false
  override val writePrivileges: Set[TableWritePrivilege] = Set(TableWritePrivilege.INSERT)
  override def withNewQuery(newQuery: LogicalPlan): InsertOnlyMerge = copy(query = newQuery)
  override def withNewTable(newTable: NamedRelation): InsertOnlyMerge = copy(table = newTable)
  override def storeAnalyzedQuery(): Command = copy(analyzedQuery = Some(query))
  override protected def withNewChildInternal(newChild: LogicalPlan): InsertOnlyMerge =
    copy(query = newChild)
}

/**
 * Overwrite data matching a filter in an existing table.
 */
case class OverwriteByExpression(
    table: NamedRelation,
    deleteExpr: Expression,
    query: LogicalPlan,
    writeOptions: Map[String, String],
    isByName: Boolean,
    withSchemaEvolution: Boolean,
    write: Option[Write] = None,
    analyzedQuery: Option[LogicalPlan] = None,
    override val output: Seq[Attribute] = V2CommandOutputs.insertOutput)
  extends V2WriteCommand with TransactionalWrite {
  override val writePrivileges: Set[TableWritePrivilege] =
    Set(TableWritePrivilege.INSERT, TableWritePrivilege.DELETE)
  override lazy val resolved: Boolean = {
    table.resolved && query.resolved && outputResolved && deleteExpr.resolved
  }
  override def inputSet: AttributeSet = AttributeSet(table.output)
  override def withNewQuery(newQuery: LogicalPlan): OverwriteByExpression = {
    copy(query = newQuery)
  }
  override def withNewTable(newTable: NamedRelation): OverwriteByExpression = {
    copy(table = newTable)
  }

  override def storeAnalyzedQuery(): Command = copy(analyzedQuery = Some(query))
  override protected def withNewChildInternal(newChild: LogicalPlan): OverwriteByExpression =
    copy(query = newChild)
}

object OverwriteByExpression {
  def byName(
      table: NamedRelation,
      df: LogicalPlan,
      deleteExpr: Expression,
      writeOptions: Map[String, String] = Map.empty,
      withSchemaEvolution: Boolean = false): OverwriteByExpression = {
    OverwriteByExpression(
      table,
      deleteExpr,
      df,
      writeOptions,
      isByName = true,
      withSchemaEvolution)
  }

  def byPosition(
      table: NamedRelation,
      query: LogicalPlan,
      deleteExpr: Expression,
      writeOptions: Map[String, String] = Map.empty,
      withSchemaEvolution: Boolean = false): OverwriteByExpression = {
    OverwriteByExpression(
      table,
      deleteExpr,
      query,
      writeOptions,
      isByName = false,
      withSchemaEvolution)
  }
}

/**
 * Dynamically overwrite partitions in an existing table.
 */
case class OverwritePartitionsDynamic(
    table: NamedRelation,
    query: LogicalPlan,
    writeOptions: Map[String, String],
    isByName: Boolean,
    withSchemaEvolution: Boolean,
    write: Option[Write] = None,
    override val output: Seq[Attribute] = V2CommandOutputs.insertOutput)
  extends V2WriteCommand with TransactionalWrite {
  override val writePrivileges: Set[TableWritePrivilege] =
    Set(TableWritePrivilege.INSERT, TableWritePrivilege.DELETE)
  override def withNewQuery(newQuery: LogicalPlan): OverwritePartitionsDynamic = {
    copy(query = newQuery)
  }
  override def withNewTable(newTable: NamedRelation): OverwritePartitionsDynamic = {
    copy(table = newTable)
  }

  // OverwritePartitionsDynamic has no v1 fallback
  override def storeAnalyzedQuery(): Command = this

  override protected def withNewChildInternal(newChild: LogicalPlan): OverwritePartitionsDynamic =
    copy(query = newChild)
}

object OverwritePartitionsDynamic {
  def byName(
      table: NamedRelation,
      df: LogicalPlan,
      writeOptions: Map[String, String] = Map.empty,
      withSchemaEvolution: Boolean = false): OverwritePartitionsDynamic = {
    OverwritePartitionsDynamic(
      table,
      df,
      writeOptions,
      isByName = true,
      withSchemaEvolution)
  }

  def byPosition(
      table: NamedRelation,
      query: LogicalPlan,
      writeOptions: Map[String, String] = Map.empty,
      withSchemaEvolution: Boolean = false): OverwritePartitionsDynamic = {
    OverwritePartitionsDynamic(
      table,
      query,
      writeOptions,
      isByName = false,
      withSchemaEvolution)
  }
}

trait RowLevelWrite extends V2WriteCommand with SupportsSubquery {
  def operation: RowLevelOperation
  def condition: Expression
  def originalTable: NamedRelation
  def projections: RowLevelWriteProjections

  /**
   * The write reads the operation column at ordinal 0 and other query columns only through
   * projections, by ordinal. Any other query column can be pruned with [[withPrunedQuery]]. An
   * ordinal the query does not have is skipped, so that the plan can still be printed;
   * [[checkProjectionOrdinals]] rejects it.
   */
  override lazy val references: AttributeSet = {
    val queryOutput = query.output.toIndexedSeq
    AttributeSet(readOrdinals.filter(queryOutput.isDefinedAt).map(queryOutput))
  }

  private def readOrdinals: Seq[Int] = 0 +: projections.all.flatMap(_.colOrdinals)

  /** Fails if a projection reads an ordinal that the query does not have. */
  def checkProjectionOrdinals(): Unit = {
    val numColumns = query.output.length
    readOrdinals.find(ordinal => ordinal < 0 || ordinal >= numColumns).foreach { ordinal =>
      throw SparkException.internalError(
        s"A projection of $nodeName reads ordinal $ordinal of a query with $numColumns columns.")
    }
  }

  /**
   * Replaces the query with a pruned one and moves the projections to the new ordinals. Each
   * column a projection reads is found in the new query by exprId, so the new query may order its
   * columns differently, but it must keep every column the write reads and the operation column
   * first.
   */
  final def withPrunedQuery(newQuery: LogicalPlan): RowLevelWrite = {
    checkProjectionOrdinals()
    val queryOutput = query.output.toIndexedSeq
    val newQueryOutput = newQuery.output
    if (newQueryOutput.headOption.map(_.exprId) != queryOutput.headOption.map(_.exprId)) {
      throw SparkException.internalError(
        s"The pruned query of $nodeName must start with the operation column.")
    }
    val newOrdinals = newQueryOutput.map(_.exprId).zipWithIndex.toMap
    val ordinalMap = readOrdinals.distinct.map { ordinal =>
      val attr = queryOutput(ordinal)
      ordinal -> newOrdinals.getOrElse(attr.exprId, throw SparkException.internalError(
        s"The pruned query of $nodeName drops $attr, which a projection reads."))
    }.toMap
    withRemappedQuery(newQuery, ordinalMap)
  }

  /** Replaces the query and remaps the projections with the given ordinal map. */
  protected def withRemappedQuery(newQuery: LogicalPlan, ordinalMap: Int => Int): RowLevelWrite

  protected def operationResolved: Boolean = {
    val attr = query.output.head
    attr.name == RowDeltaUtils.OPERATION_COLUMN && attr.dataType == IntegerType && !attr.nullable
  }

  protected def projectedMetadataAttrs: Seq[Attribute] = {
    V2ExpressionUtils.resolveRefs[AttributeReference](
      operation.requiredMetadataAttributes.toImmutableArraySeq,
      originalTable)
  }
}

object RowLevelWrite {
  /**
   * The names of the data columns of a write relation or table, in order. The output of a table
   * that accepts any schema may include its metadata columns, which a row-level write does not
   * write.
   */
  def dataColumnNames(relation: LogicalPlan): Seq[String] = {
    relation.output.filterNot(attr => MetadataAttribute.isValid(attr.metadata)).map(_.name)
  }
}

/**
 * Replace groups of data in an existing table during a row-level operation.
 *
 * This node is constructed in rules that rewrite DELETE, UPDATE, MERGE operations for data sources
 * that can replace groups of data (e.g. files, partitions).
 *
 * @param table a plan that references a row-level operation table
 * @param condition a condition that defines matching groups
 * @param query a query with records that should replace the records that were read
 * @param originalTable a plan for the original table for which the row-level command was triggered
 * @param output the output attributes inherited from the original row-level command
 * @param groupFilterCondition a condition that can be used to filter groups at runtime
 * @param write a logical write, if already constructed
 */
case class ReplaceData(
    table: NamedRelation,
    condition: Expression,
    query: LogicalPlan,
    originalTable: NamedRelation,
    projections: ReplaceDataProjections,
    override val output: Seq[Attribute],
    groupFilterCondition: Option[Expression] = None,
    write: Option[Write] = None) extends RowLevelWrite {

  override val isByName: Boolean = false
  override val withSchemaEvolution: Boolean = false
  override def writePrivileges: Set[TableWritePrivilege] =
    throw SparkException.internalError("ReplaceData.writePrivileges should not be called.")

  override def stringArgs: Iterator[Any] = Iterator(table, query, write)

  lazy val operation: RowLevelOperation = {
    EliminateSubqueryAliases(table) match {
      case ExtractV2Table(RowLevelOperationTable(_, operation)) =>
        operation
      case _ =>
        throw new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3057",
          messageParameters = Map("table" -> table.toString))
    }
  }

  override def outputResolved: Boolean = {
    assert(table.resolved && query.resolved,
      "`outputResolved` can only be called when `table` and `query` are both resolved.")
    operationResolved && rowAttrsResolved && metadataAttrsResolved
  }

  // validates row projection output is compatible with table attributes
  private def rowAttrsResolved: Boolean = {
    val inRowAttrs = DataTypeUtils.toAttributes(projections.rowProjection.schema)
    table.skipSchemaResolution || areCompatible(inRowAttrs, table.output)
  }

  // validates metadata projection output is compatible with metadata attributes
  private def metadataAttrsResolved: Boolean = {
    val outMetadataAttrs = projectedMetadataAttrs.map {
      case attr if isMetadataNullabilityPreserved(attr) => attr
      case attr => attr.withNullability(true)
    }
    val inMetadataAttrs = projections.metadataProjection match {
      case Some(projection) => DataTypeUtils.toAttributes(projection.schema)
      case None => Nil
    }
    areCompatible(inMetadataAttrs, outMetadataAttrs)
  }

  private def isMetadataNullabilityPreserved(attr: Attribute): Boolean = {
    operation.command == DELETE || MetadataAttribute.isPreservedOnUpdate(attr)
  }

  override def withNewQuery(newQuery: LogicalPlan): ReplaceData = copy(query = newQuery)

  override protected def withRemappedQuery(
      newQuery: LogicalPlan,
      ordinalMap: Int => Int): ReplaceData = {
    copy(query = newQuery, projections = projections.remapOrdinals(ordinalMap))
  }

  override def withNewTable(newTable: NamedRelation): ReplaceData = copy(table = newTable)

  // ReplaceData has no v1 fallback
  override def storeAnalyzedQuery(): Command = this

  override protected def withNewChildInternal(newChild: LogicalPlan): ReplaceData = {
    copy(query = newChild)
  }

  override protected def nodePatternsInternal(): Seq[TreePattern] = Seq(REPLACE_DATA)
}

/**
 * Writes a delta of rows to an existing table during a row-level operation.
 *
 * This node references a query that translates a logical DELETE, UPDATE, MERGE operation into
 * a set of row-level changes to be encoded in the table. Each row in the query represents either
 * a delete, update or insert and stores the operation type in a special column.
 *
 * This node is constructed in rules that rewrite DELETE, UPDATE, MERGE operations for data sources
 * that can handle deltas of rows.
 *
 * @param table a plan that references a row-level operation table
 * @param condition a condition that defines matching records
 * @param query a query with a delta of records that should written
 * @param originalTable a plan for the original table for which the row-level command was triggered
 * @param projections projections for row ID, row, metadata attributes
 * @param output the output attributes inherited from the original row-level command
 * @param groupFilterCondition a condition that can be used to filter groups at runtime
 * @param write a logical write, if already constructed
 */
case class WriteDelta(
    table: NamedRelation,
    condition: Expression,
    query: LogicalPlan,
    originalTable: NamedRelation,
    projections: WriteDeltaProjections,
    override val output: Seq[Attribute],
    groupFilterCondition: Option[Expression] = None,
    write: Option[DeltaWrite] = None) extends RowLevelWrite {

  override val isByName: Boolean = false
  override val withSchemaEvolution: Boolean = false
  override def writePrivileges: Set[TableWritePrivilege] =
    throw SparkException.internalError("WriteDelta.writePrivileges should not be called.")

  override def stringArgs: Iterator[Any] = Iterator(table, query, write)

  lazy val operation: SupportsDelta = {
    EliminateSubqueryAliases(table) match {
      case ExtractV2Table(RowLevelOperationTable(_, operation)) =>
        operation.asInstanceOf[SupportsDelta]
      case _ =>
        throw new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3057",
          messageParameters = Map("table" -> table.toString))
    }
  }

  override def outputResolved: Boolean = {
    assert(table.resolved && query.resolved,
      "`outputResolved` can only be called when `table` and `query` are both resolved.")
    operationResolved && rowAttrsResolved && rowIdAttrsResolved && metadataAttrsResolved
  }

  // validates row projection output is compatible with table attributes
  private def rowAttrsResolved: Boolean = {
    val outRowAttrs = if (operation.command == DELETE) Nil else table.output
    val inRowAttrs = projections.rowProjection match {
      case Some(projection) => DataTypeUtils.toAttributes(projection.schema)
      case None => Nil
    }
    table.skipSchemaResolution || areCompatible(inRowAttrs, outRowAttrs)
  }

  // validates row ID projection output is compatible with row ID attributes
  private def rowIdAttrsResolved: Boolean = {
    val outRowIdAttrs = V2ExpressionUtils.resolveRefs[AttributeReference](
      operation.rowId.toImmutableArraySeq,
      originalTable)
    val inRowIdAttrs = DataTypeUtils.toAttributes(projections.rowIdProjection.schema)
    areCompatible(inRowIdAttrs, outRowIdAttrs)
  }

  // validates metadata projection output is compatible with metadata attributes
  private def metadataAttrsResolved: Boolean = {
    val outMetadataAttrs = projectedMetadataAttrs.map {
      case attr if isMetadataNullabilityPreserved(attr) => attr
      case attr => attr.withNullability(true)
    }
    val inMetadataAttrs = projections.metadataProjection match {
      case Some(projection) => DataTypeUtils.toAttributes(projection.schema)
      case None => Nil
    }
    areCompatible(inMetadataAttrs, outMetadataAttrs)
  }

  private def isMetadataNullabilityPreserved(attr: Attribute): Boolean = {
    operation.command match {
      case DELETE =>
        MetadataAttribute.isPreservedOnDelete(attr)
      case UPDATE | MERGE if operation.representUpdateAsDeleteAndInsert =>
        MetadataAttribute.isPreservedOnDelete(attr) && MetadataAttribute.isPreservedOnReinsert(attr)
      case UPDATE =>
        MetadataAttribute.isPreservedOnUpdate(attr)
      case MERGE =>
        MetadataAttribute.isPreservedOnDelete(attr) && MetadataAttribute.isPreservedOnUpdate(attr)
    }
  }

  override def withNewQuery(newQuery: LogicalPlan): V2WriteCommand = copy(query = newQuery)

  override protected def withRemappedQuery(
      newQuery: LogicalPlan,
      ordinalMap: Int => Int): WriteDelta = {
    copy(query = newQuery, projections = projections.remapOrdinals(ordinalMap))
  }

  override def withNewTable(newTable: NamedRelation): V2WriteCommand = copy(table = newTable)

  // WriteDelta has no v1 fallback
  override def storeAnalyzedQuery(): Command = this

  override protected def withNewChildInternal(newChild: LogicalPlan): WriteDelta = {
    copy(query = newChild)
  }

  override protected def nodePatternsInternal(): Seq[TreePattern] = Seq(WRITE_DELTA)
}

trait V2CreateTableAsSelectPlan
  extends V2CreateTablePlan
    with AnalysisOnlyCommand
    with CTEInChildren
    with TransactionalWrite {
  def query: LogicalPlan
  override def table: LogicalPlan = name

  override def withCTEDefs(cteDefs: Seq[CTERelationDef]): LogicalPlan = {
    withNameAndQuery(newName = name, newQuery = WithCTE(query, cteDefs))
  }

  override lazy val resolved: Boolean = childrenResolved && expressions.forall(_.resolved) && {
    // the table schema is created from the query schema, so the only resolution needed is to check
    // that the columns referenced by the table's partitioning exist in the query schema
    val references = partitioning.flatMap(_.references).toSet
    references.map(_.fieldNames.toImmutableArraySeq)
      .forall(query.schema.findNestedField(_).isDefined)
  }

  override def childrenToAnalyze: Seq[LogicalPlan] = Seq(name, query)

  override lazy val tableSchema: StructType = query.schema

  override def columns: Seq[ColumnDefinition] = {
    query.schema.map { field =>
      ColumnDefinition(
        field.name,
        field.dataType,
        field.nullable,
        field.getComment(),
        // The input query can't define column default/generation expressions.
        defaultValue = None,
        generationExpression = None,
        metadata = field.metadata
      )
    }
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[LogicalPlan]): V2CreateTableAsSelectPlan = {
    assert(!isAnalyzed)
    newChildren match {
      case Seq(newName, newQuery) =>
        withNameAndQuery(newName, newQuery)
      case others =>
        throw new SparkIllegalArgumentException(
          errorClass = "_LEGACY_ERROR_TEMP_3218",
          messageParameters = Map("others" -> others.toString()))
    }
  }

  protected def withNameAndQuery(
      newName: LogicalPlan,
      newQuery: LogicalPlan): V2CreateTableAsSelectPlan
}

/** A trait used for logical plan nodes that create or replace V2 table definitions. */
trait V2CreateTablePlan extends LogicalPlan {
  def name: LogicalPlan

  def partitioning: Seq[Transform]

  def columns: Seq[ColumnDefinition]

  lazy val tableSchema: StructType = StructType(columns.map(_.toV1Column))

  def tableName: Identifier = {
    assert(name.resolved)
    name.asInstanceOf[ResolvedIdentifier].identifier
  }

  /** The requested write ordering, empty when the statement did not ask for one. */
  def writeOrdering: Seq[V2SortOrder]

  /**
   * Creates a copy of this node with the new partitioning transforms. This method is used to
   * rewrite the partition transforms normalized according to the table schema.
   */
  def withPartitioning(rewritten: Seq[Transform]): V2CreateTablePlan

  /** Creates a copy of this node with the new write ordering. */
  def withWriteOrdering(rewritten: Seq[V2SortOrder]): V2CreateTablePlan
}

/**
 * Create a new table with a v2 catalog.
 */
case class CreateTable(
    name: LogicalPlan,
    columns: Seq[ColumnDefinition],
    partitioning: Seq[Transform],
    tableSpec: TableSpecBase,
    ignoreIfExists: Boolean,
    // Null writeDistributionMode means the statement did not request one.
    writeDistributionMode: WriteDistributionMode = null,
    writeOrdering: Seq[V2SortOrder] = Seq.empty)
  extends UnaryCommand with V2CreateTablePlan {

  override def child: LogicalPlan = name

  override protected def withNewChildInternal(newChild: LogicalPlan): V2CreateTablePlan =
    copy(name = newChild)

  override def withPartitioning(rewritten: Seq[Transform]): V2CreateTablePlan = {
    this.copy(partitioning = rewritten)
  }

  override def withWriteOrdering(rewritten: Seq[V2SortOrder]): V2CreateTablePlan = {
    this.copy(writeOrdering = rewritten)
  }
}

/**
 * Create a new table with the same schema/partitioning as an existing table or view,
 * for use with a v2 catalog.
 *
 * @param name        Target table identifier. Starts as UnresolvedIdentifier, resolved to
 *                    ResolvedIdentifier by ResolveCatalogs.
 * @param source      Source table or view. Starts as UnresolvedTableOrView, resolved to
 *                    ResolvedTable / ResolvedPersistentView / ResolvedTempView by ResolveRelations.
 * @param location    User-specified LOCATION. None if not specified.
 * @param provider    User-specified USING provider. None if not specified.
 * @param serdeInfo   User-specified STORED AS / ROW FORMAT (Hive-style). None if not specified.
 *                    Kept separate from [[location]] so that [[ResolveSessionCatalog]] can
 *                    reconstruct the full
 *                    [[org.apache.spark.sql.catalyst.catalog.CatalogStorageFormat]]
 *                    for the V1 fallback path without pulling V1 catalog types into this plan.
 * @param properties  User-specified TBLPROPERTIES.
 * @param ifNotExists IF NOT EXISTS flag.
 */
case class CreateTableLike(
    name: LogicalPlan,
    source: LogicalPlan,
    location: Option[String],
    provider: Option[String],
    serdeInfo: Option[SerdeInfo],
    properties: Map[String, String],
    ifNotExists: Boolean) extends BinaryCommand {

  override def left: LogicalPlan = name
  override def right: LogicalPlan = source

  override protected def withNewChildrenInternal(
      newLeft: LogicalPlan, newRight: LogicalPlan): CreateTableLike =
    copy(name = newLeft, source = newRight)
}

/**
 * Create a new table from a select query with a v2 catalog.
 */
case class CreateTableAsSelect(
    name: LogicalPlan,
    partitioning: Seq[Transform],
    query: LogicalPlan,
    tableSpec: TableSpecBase,
    writeOptions: Map[String, String],
    ignoreIfExists: Boolean,
    isAnalyzed: Boolean = false,
    // Null writeDistributionMode means the statement did not request one.
    writeDistributionMode: WriteDistributionMode = null,
    writeOrdering: Seq[V2SortOrder] = Seq.empty,
    override val output: Seq[Attribute] = V2CommandOutputs.insertOutput)
  extends V2CreateTableAsSelectPlan {

  override def markAsAnalyzed(ac: AnalysisContext): LogicalPlan = copy(isAnalyzed = true)

  override def withPartitioning(rewritten: Seq[Transform]): V2CreateTablePlan = {
    this.copy(partitioning = rewritten)
  }

  override def withWriteOrdering(rewritten: Seq[V2SortOrder]): V2CreateTablePlan = {
    this.copy(writeOrdering = rewritten)
  }

  override protected def withNameAndQuery(
      newName: LogicalPlan,
      newQuery: LogicalPlan): CreateTableAsSelect = {
    copy(name = newName, query = newQuery)
  }
}

/**
 * The base command representation for a statement that can be part of a Declarative Pipeline to
 * define a pipeline dataset (MV or ST).
 */
trait CreatePipelineDataset extends Command {
  // The name of the dataset.
  val name: LogicalPlan

  // The user specified columns for the dataset.
  val columns: Seq[ColumnDefinition]

  // The user specified column-based partitioning for the dataset.
  val partitioning: Seq[Transform]

  // Additional table specs for the dataset.
  val tableSpec: TableSpecBase

  // Whether the dataset should only be created if it doesn't already exist.
  val ifNotExists: Boolean
}

/**
 * An extension of the base command representation that represents a CTAS style CREATE statement.
 */
trait CreatePipelineDatasetAsSelect
  extends BinaryCommand
  with CreatePipelineDataset
  with CTEInChildren {

  // The logical plan of the CTAS subquery for the pipeline dataset.
  val query: LogicalPlan

  // The text representation of the CTAS subquery for the dataset.
  val originalText: String

  override def left: LogicalPlan = name
  override def right: LogicalPlan = query

  override def withCTEDefs(cteDefs: Seq[CTERelationDef]): LogicalPlan = {
    withNewChildren(Seq(name, WithCTE(query, cteDefs)))
  }
}

/**
 * Command parsed from `CREATE MATERIALIZED VIEW ... AS ...` SQL syntax. This command serves as a
 * logical representation of the matching SQL syntax and cannot be executed. Instead, it is
 * interpreted by the pipeline submodule during a pipeline execution.
 */
case class CreateMaterializedViewAsSelect(
    name: LogicalPlan,
    columns: Seq[ColumnDefinition],
    partitioning: Seq[Transform],
    tableSpec: TableSpecBase,
    query: LogicalPlan,
    originalText: String,
    ifNotExists: Boolean)
  extends CreatePipelineDatasetAsSelect {
  override protected def withNewChildrenInternal(
      newLeft: LogicalPlan, newRight: LogicalPlan): LogicalPlan =
    copy(name = newLeft, query = newRight)
}

/**
 * Command parsed from `CREATE STREAMING TABLE ... AS ...` SQL syntax. This command serves as a
 * logical representation of the matching SQL syntax and cannot be executed. Instead, it is
 * interpreted by the pipeline submodule during a pipeline execution.
 */
case class CreateStreamingTableAsSelect(
    name: LogicalPlan,
    columns: Seq[ColumnDefinition],
    partitioning: Seq[Transform],
    tableSpec: TableSpecBase,
    query: LogicalPlan,
    originalText: String,
    ifNotExists: Boolean)
  extends CreatePipelineDatasetAsSelect {
  override protected def withNewChildrenInternal(
      newLeft: LogicalPlan, newRight: LogicalPlan): LogicalPlan =
    copy(name = newLeft, query = newRight)
}

/**
 * Command parsed from `CREATE STREAMING TABLE ...` SQL syntax. This command serves as a logical
 * representation of the matching SQL syntax and cannot be executed. It is instead interpreted by
 * the pipeline submodule during a pipeline execution.
 *
 * Differs from [[CreateStreamingTableAsSelect]] in that the AS [subquery] clause is not provided
 * in this statement. This is allowed for streaming tables, where it is valid for a streaming table
 * to be defined without a subquery, and populated by standalone pipeline flows instead. This
 * behavior is not applicable or materialized views.
 */
case class CreateStreamingTable(
    name: LogicalPlan,
    columns: Seq[ColumnDefinition],
    partitioning: Seq[Transform],
    tableSpec: TableSpecBase,
    ifNotExists: Boolean
) extends UnaryCommand with CreatePipelineDataset {
  override def child: LogicalPlan = name

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(name = newChild)
}

/**
 * Command parsed from `CREATE STREAMING TABLE <name> FLOW AUTO CDC ...` SQL syntax.
 * This command serves as a parse-time placeholder for a pipeline CDC definition and cannot
 * be executed directly. It is instead interpreted by the pipeline submodule during a pipeline
 * execution.
 *
 * The target of the CDC operation is the streaming table itself (given by [[name]]).
 *
 * [[name]] and [[source]] are exposed as the node's children (left and right respectively) so the
 * analyzer resolves them through the normal plan resolution path, mirroring how
 * [[CreatePipelineDatasetAsSelect]] exposes its name and query.
 *
 * @param name           The streaming table name, which also serves as the CDC target. Exposed as
 *                       the node's left child.
 * @param columns        User-specified columns for the streaming table.
 * @param partitioning   Column-based partitioning for the streaming table.
 * @param tableSpec      Additional table specs.
 * @param ifNotExists    Whether the table should only be created if it doesn't already exist.
 * @param source         The source relation providing the change events, parsed from a general
 *                       `relationPrimary` (typically a STREAM(...) source marked as a streaming
 *                       read). Exposed as the node's right child.
 * @param keys           Column(s) that uniquely identify a row in the target table.
 * @param deleteCondition An optional expression that marks a source row as a DELETE operation.
 * @param sequenceByExpr Expression that orders CDC events to resolve out-of-order arrivals.
 * @param includeColumns An explicit list of source columns to include. [[None]] when no COLUMNS
 *                       clause was specified. Mutually exclusive with [[excludeColumns]].
 * @param excludeColumns Source columns to exclude. [[None]] when no COLUMNS clause was specified.
 *                       Mutually exclusive with [[includeColumns]].
 * @param storedAsScdType The SCD type of the target table, from `STORED AS SCD TYPE <n>`. 1 for
 *                       SCD Type 1 (upsert) and 2 for SCD Type 2 (history-tracking). Defaults to
 *                       1 when no `STORED AS` clause is specified.
 * @param trackHistoryColumns SCD2-only. An explicit list of columns whose value change opens a
 *                       new history record, from `TRACK HISTORY ON (...)`. [[None]] when no TRACK
 *                       HISTORY clause was specified. Mutually exclusive with
 *                       [[trackHistoryExceptColumns]].
 * @param trackHistoryExceptColumns SCD2-only. Columns excluded from history tracking, from
 *                       `TRACK HISTORY ON * EXCEPT (...)`. [[None]] when no TRACK HISTORY clause
 *                       was specified. Mutually exclusive with [[trackHistoryColumns]].
 * @param ignoreNullUpdates Whether an `IGNORE NULL UPDATES` clause was specified. When true, null
 *                       values in an incoming update are ignored and the existing target value is
 *                       preserved. The bare clause applies to all columns; the two column lists
 *                       below scope it to a subset.
 * @param ignoreNullUpdatesColumns The subset of columns for which null updates are ignored, from
 *                       `IGNORE NULL UPDATES ON (...)`. [[None]] when the clause is absent or names
 *                       no subset. Mutually exclusive with [[ignoreNullUpdatesExceptColumns]].
 * @param ignoreNullUpdatesExceptColumns The columns for which null updates overwrite the target
 *                       (nulls are ignored for all others), from
 *                       `IGNORE NULL UPDATES ON * EXCEPT (...)`. [[None]] when the clause is absent
 *                       or names no subset. Mutually exclusive with [[ignoreNullUpdatesColumns]].
 */
case class CreateStreamingTableAutoCdc(
    name: LogicalPlan,
    columns: Seq[ColumnDefinition],
    partitioning: Seq[Transform],
    tableSpec: TableSpecBase,
    ifNotExists: Boolean,
    source: LogicalPlan,
    keys: Seq[UnresolvedAttribute],
    deleteCondition: Option[Expression],
    sequenceByExpr: Expression,
    includeColumns: Option[Seq[UnresolvedAttribute]],
    excludeColumns: Option[Seq[UnresolvedAttribute]],
    storedAsScdType: Int,
    trackHistoryColumns: Option[Seq[UnresolvedAttribute]],
    trackHistoryExceptColumns: Option[Seq[UnresolvedAttribute]],
    ignoreNullUpdates: Boolean,
    ignoreNullUpdatesColumns: Option[Seq[UnresolvedAttribute]],
    ignoreNullUpdatesExceptColumns: Option[Seq[UnresolvedAttribute]]
) extends BinaryCommand with CreatePipelineDataset {
  override def left: LogicalPlan = name
  override def right: LogicalPlan = source

  override protected def withNewChildrenInternal(
      newLeft: LogicalPlan, newRight: LogicalPlan): CreateStreamingTableAutoCdc =
    copy(name = newLeft, source = newRight)
}

/**
 * Replace a table with a v2 catalog.
 *
 * If the table does not exist, and orCreate is true, then it will be created.
 * If the table does not exist, and orCreate is false, then an exception will be thrown.
 *
 * The persisted table will have no contents as a result of this operation.
 */
case class ReplaceTable(
    name: LogicalPlan,
    columns: Seq[ColumnDefinition],
    partitioning: Seq[Transform],
    tableSpec: TableSpecBase,
    orCreate: Boolean,
    // Null writeDistributionMode means the statement did not request one.
    writeDistributionMode: WriteDistributionMode = null,
    writeOrdering: Seq[V2SortOrder] = Seq.empty)
  extends UnaryCommand with V2CreateTablePlan {

  override def child: LogicalPlan = name

  override protected def withNewChildInternal(newChild: LogicalPlan): V2CreateTablePlan =
    copy(name = newChild)

  override def withPartitioning(rewritten: Seq[Transform]): V2CreateTablePlan = {
    this.copy(partitioning = rewritten)
  }

  override def withWriteOrdering(rewritten: Seq[V2SortOrder]): V2CreateTablePlan = {
    this.copy(writeOrdering = rewritten)
  }
}

/**
 * Replaces a table from a select query with a v2 catalog.
 *
 * If the table does not exist, and orCreate is true, then it will be created.
 * If the table does not exist, and orCreate is false, then an exception will be thrown.
 */
case class ReplaceTableAsSelect(
    name: LogicalPlan,
    partitioning: Seq[Transform],
    query: LogicalPlan,
    tableSpec: TableSpecBase,
    writeOptions: Map[String, String],
    orCreate: Boolean,
    isAnalyzed: Boolean = false,
    // Null writeDistributionMode means the statement did not request one.
    writeDistributionMode: WriteDistributionMode = null,
    writeOrdering: Seq[V2SortOrder] = Seq.empty,
    override val output: Seq[Attribute] = V2CommandOutputs.insertOutput)
  extends V2CreateTableAsSelectPlan {

  override def markAsAnalyzed(ac: AnalysisContext): LogicalPlan = {
    copy(isAnalyzed = true)
  }

  override def withPartitioning(rewritten: Seq[Transform]): V2CreateTablePlan = {
    this.copy(partitioning = rewritten)
  }

  override def withWriteOrdering(rewritten: Seq[V2SortOrder]): V2CreateTablePlan = {
    this.copy(writeOrdering = rewritten)
  }

  override protected def withNameAndQuery(
      newName: LogicalPlan,
      newQuery: LogicalPlan): ReplaceTableAsSelect = {
    copy(name = newName, query = newQuery)
  }
}

/**
 * The logical plan of the CREATE NAMESPACE command.
 */
case class CreateNamespace(
    name: LogicalPlan,
    ifNotExists: Boolean,
    properties: Map[String, String]) extends UnaryCommand {
  override def child: LogicalPlan = name
  override protected def withNewChildInternal(newChild: LogicalPlan): CreateNamespace =
    copy(name = newChild)
}

/**
 * The logical plan of the DROP NAMESPACE command.
 */
case class DropNamespace(
    namespace: LogicalPlan,
    ifExists: Boolean,
    cascade: Boolean) extends UnaryCommand {
  override def child: LogicalPlan = namespace
  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(namespace = newChild)
}

/**
 * The logical plan of the DESCRIBE NAMESPACE command.
 */
case class DescribeNamespace(
    namespace: LogicalPlan,
    extended: Boolean,
    override val output: Seq[Attribute] = DescribeNamespace.getOutputAttrs) extends UnaryCommand {
  override def child: LogicalPlan = namespace
  override protected def withNewChildInternal(newChild: LogicalPlan): DescribeNamespace =
    copy(namespace = newChild)
}

object DescribeNamespace {
  def getOutputAttrs: Seq[Attribute] = Seq(
    AttributeReference("info_name", StringType, nullable = false,
      new MetadataBuilder().putString("comment", "name of the namespace info").build())(),
    AttributeReference("info_value", StringType, nullable = true,
      new MetadataBuilder().putString("comment", "value of the namespace info").build())())
}

/**
 * The logical plan of the ALTER (DATABASE|SCHEMA|NAMESPACE) ... SET (DBPROPERTIES|PROPERTIES)
 * command.
 */
case class SetNamespaceProperties(
    namespace: LogicalPlan,
    properties: Map[String, String]) extends UnaryCommand {
  override def child: LogicalPlan = namespace
  override protected def withNewChildInternal(newChild: LogicalPlan): SetNamespaceProperties =
    copy(namespace = newChild)
}

/**
 * The logical plan of the ALTER (DATABASE|SCHEMA|NAMESPACE) ... SET LOCATION command.
 */
case class SetNamespaceLocation(
    namespace: LogicalPlan,
    location: String) extends UnaryCommand {
  override def child: LogicalPlan = namespace
  override protected def withNewChildInternal(newChild: LogicalPlan): SetNamespaceLocation =
    copy(namespace = newChild)
}

/**
 * The logical plan of the DESCRIBE relation_name command.
 */
case class DescribeRelation(
    relation: LogicalPlan,
    isExtended: Boolean,
    override val output: Seq[Attribute] = DescribeRelation.getOutputAttrs) extends UnaryCommand {
  override def child: LogicalPlan = relation
  override protected def withNewChildInternal(newChild: LogicalPlan): DescribeRelation =
    copy(relation = newChild)
}

object DescribeRelation {
  def getOutputAttrs: Seq[Attribute] = DescribeCommandSchema.describeTableAttributes()
}

/**
 * The logical plan of the DESCRIBE relation_name PARTITION command.
 */
case class DescribeTablePartition(
    table: LogicalPlan,
    partitionSpec: PartitionSpec,
    isExtended: Boolean,
    override val output: Seq[Attribute] = DescribeRelation.getOutputAttrs)
  extends V2PartitionCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): DescribeTablePartition =
    copy(table = newChild)
}

/**
 * The logical plan of the DESCRIBE relation_name col_name command.
 */
case class DescribeColumn(
    relation: LogicalPlan,
    column: Expression,
    isExtended: Boolean,
    override val output: Seq[Attribute] = DescribeColumn.getOutputAttrs) extends UnaryCommand {
  override def child: LogicalPlan = relation
  override protected def withNewChildInternal(newChild: LogicalPlan): DescribeColumn =
    copy(relation = newChild)
}

object DescribeColumn {
  def getOutputAttrs: Seq[Attribute] = DescribeCommandSchema.describeColumnAttributes()

  /**
   * Extract the column nameParts from the (possibly resolved) column expression on a
   * `DescribeColumn` command. Used by both the v1 rewrite in `ResolveSessionCatalog` and the
   * v2 strategy case in `DataSourceV2Strategy` -- centralizing the unwrap means the two paths
   * cannot drift.
   *
   * `ResolveReferences` typically resolves the column against the relation's `output`, so we
   * see an `Attribute` here. The legacy `UnresolvedAttribute` form is also accepted (e.g. when
   * the column name doesn't exist in the relation and resolution is skipped). `Alias`
   * indicates a nested-column reference (`a.b`) which `ResolveReferences` rewrites to
   * `Alias(GetStructField(...), b)` -- nested columns are unsupported on this command.
   */
  def extractColumnNameParts(column: org.apache.spark.sql.catalyst.expressions.Expression)
      : Seq[String] = {
    import org.apache.spark.SparkException
    import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
    import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute}
    import org.apache.spark.sql.errors.QueryCompilationErrors
    column match {
      case u: UnresolvedAttribute => u.nameParts
      case a: Attribute => a.qualifier :+ a.name
      case a: Alias =>
        throw QueryCompilationErrors.describeNestedColumnNotSupportedError(
          nestedColumnNameParts(a))
      case _ =>
        throw SparkException.internalError(s"[BUG] unexpected column expression: $column")
    }
  }

  /**
   * The name parts of a nested column that `ResolveReferences` resolved to field extractions,
   * such as `col`, `x` for `Alias(GetStructField(col, _, Some("x")), "x")` or `m`, `x` for
   * `Alias(GetMapValue(m, Literal("x")), "x")`. Reading them from the extractions keeps field
   * names that contain dots intact.
   */
  def nestedColumnNameParts(column: Expression): Seq[String] = {
    def nameParts(e: Expression): Option[Seq[String]] = e match {
      case Alias(child, _) => nameParts(child)
      case a: Attribute => Some(Seq(a.name))
      case g: GetStructField => nameParts(g.child).map(_ :+ g.extractFieldName)
      case g: GetArrayStructFields => nameParts(g.child).map(_ :+ g.field.name)
      case GetMapValue(child, Literal(key, _: StringType)) if key != null =>
        nameParts(child).map(_ :+ key.toString)
      case _ => None
    }
    val unaliased = column match {
      case Alias(child, _) => child
      case other => other
    }
    nameParts(column).getOrElse(Seq(toPrettySQL(unaliased)))
  }
}

/**
 * The logical plan of the DELETE FROM command.
 */
case class DeleteFromTable(
    table: LogicalPlan,
    condition: Expression,
    override val output: Seq[Attribute] = V2CommandOutputs.deleteOutput)
  extends UnaryCommand with TransactionalWrite with SupportsSubquery {
  override def child: LogicalPlan = table
  override protected def withNewChildInternal(newChild: LogicalPlan): DeleteFromTable =
    copy(table = newChild)

  override protected def nodePatternsInternal(): Seq[TreePattern] = Seq(DELETE_FROM_TABLE)
}

/**
 * The logical plan of the DELETE FROM command that can be executed using data source filters.
 *
 * As opposed to [[DeleteFromTable]], this node represents a DELETE operation where the condition
 * was converted into filters and the data source reported that it can handle all of them.
 */
case class DeleteFromTableWithFilters(
    table: LogicalPlan,
    condition: Seq[Predicate],
    override val output: Seq[Attribute],
    options: CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty()) extends LeafCommand

/**
 * The logical plan of the UPDATE TABLE command.
 */
case class UpdateTable(
    table: LogicalPlan,
    assignments: Seq[Assignment],
    condition: Option[Expression],
    override val output: Seq[Attribute] = V2CommandOutputs.updateOutput)
  extends UnaryCommand with TransactionalWrite with SupportsSubquery {

  lazy val aligned: Boolean = AssignmentUtils.aligned(table.output, assignments)

  lazy val rewritable: Boolean = {
    EliminateSubqueryAliases(table) match {
      case ExtractV2Table(_: SupportsRowLevelOperations) => true
      case _ => false
    }
  }

  override def child: LogicalPlan = table
  override protected def withNewChildInternal(newChild: LogicalPlan): UpdateTable =
    copy(table = newChild)

  def skipSchemaResolution: Boolean =
    EliminateSubqueryAliases(table) match {
      case r: NamedRelation => r.skipSchemaResolution
      case _ => false
    }

  override protected def nodePatternsInternal(): Seq[TreePattern] = Seq(UPDATE_TABLE)
}

/**
 * The logical plan of the MERGE INTO command.
 */
case class MergeIntoTable(
    targetTable: LogicalPlan,
    sourceTable: LogicalPlan,
    mergeCondition: Expression,
    matchedActions: Seq[MergeAction],
    notMatchedActions: Seq[MergeAction],
    notMatchedBySourceActions: Seq[MergeAction],
    withSchemaEvolution: Boolean,
    override val output: Seq[Attribute] = V2CommandOutputs.mergeOutput)
    extends BinaryCommand
    with WriteWithSchemaEvolution
    with SupportsSubquery
    with TransactionalWrite {

  override val table: LogicalPlan = EliminateSubqueryAliases(targetTable)

  override def withNewTable(newTable: NamedRelation): MergeIntoTable = {
    copy(targetTable = targetTable.transform { case _: NamedRelation => newTable })
  }

  override val writePrivileges: Set[TableWritePrivilege] =
    MergeIntoTable.getWritePrivileges(this)

  lazy val aligned: Boolean = {
    val actions = matchedActions ++ notMatchedActions ++ notMatchedBySourceActions
    actions.forall {
      case UpdateAction(_, assignments, _) =>
        AssignmentUtils.aligned(targetTable.output, assignments)
      case _: DeleteAction =>
        true
      case InsertAction(_, assignments) =>
        AssignmentUtils.aligned(targetTable.output, assignments)
      case _ =>
        false
    }
  }

  lazy val rewritable: Boolean = {
    EliminateSubqueryAliases(targetTable) match {
      case ExtractV2Table(_: SupportsRowLevelOperations) => true
      case _ => false
    }
  }

  lazy val duplicateResolved: Boolean =
    targetTable.outputSet.intersect(sourceTable.outputSet).isEmpty

  lazy val skipSchemaResolution: Boolean = targetTable match {
    case r: NamedRelation => r.skipSchemaResolution
    case SubqueryAlias(_, r: NamedRelation) => r.skipSchemaResolution
    case _ => false
  }

  override lazy val pendingSchemaChanges: Seq[TableChange] = {
    if (schemaEvolutionEnabled && schemaEvolutionReady) {
      val candidateChanges = MergeIntoTable.computePendingSchemaChanges(this)
      ResolveSchemaEvolution.filterSupportedChanges(table, candidateChanges)
    } else {
      Seq.empty
    }
  }

  // Guard that assignments are either resolved or candidates for evolution before
  // evaluating schema evolution. We need to use resolved assignment values to check
  // candidates; see `isSchemaEvolutionCandidate` in the MergeIntoTable companion object.
  override lazy val schemaEvolutionReady: Boolean = {
    targetTable.resolved && sourceTable.resolved && actionsSchemaEvolutionReady
  }

  private def actionsSchemaEvolutionReady: Boolean = {
    val actions = matchedActions ++ notMatchedActions
    actions.forall {
      case a: UpdateAction => MergeIntoTable.areSchemaEvolutionReady(a.assignments, sourceTable)
      case a: InsertAction => MergeIntoTable.areSchemaEvolutionReady(a.assignments, sourceTable)
      case _: DeleteAction => true
      case _ => false
    }
  }

  override def left: LogicalPlan = targetTable
  override def right: LogicalPlan = sourceTable

  override protected def withNewChildrenInternal(
      newLeft: LogicalPlan,
      newRight: LogicalPlan): MergeIntoTable = {
    copy(targetTable = newLeft, sourceTable = newRight)
  }

  override protected def nodePatternsInternal(): Seq[TreePattern] = Seq(MERGE_INTO_TABLE)
}

object MergeIntoTable {

  def getWritePrivileges(merge: MergeIntoTable): Set[TableWritePrivilege] = {
    getWritePrivileges(
      merge.matchedActions,
      merge.notMatchedActions,
      merge.notMatchedBySourceActions)
  }

  def getWritePrivileges(
      matchedActions: Iterable[MergeAction],
      notMatchedActions: Iterable[MergeAction],
      notMatchedBySourceActions: Iterable[MergeAction]): Set[TableWritePrivilege] = {
    (matchedActions ++ notMatchedActions ++ notMatchedBySourceActions)
      .collect {
        case _: DeleteAction => TableWritePrivilege.DELETE
        case _: UpdateAction | _: UpdateStarAction => TableWritePrivilege.UPDATE
        case _: InsertAction | _: InsertStarAction => TableWritePrivilege.INSERT
      }
      .toSet
  }

  private def computePendingSchemaChanges(merge: MergeIntoTable): Seq[TableChange] = {
    schemaEvolutionTriggeringAssignments(merge).flatMap {
      // New column: the key didn't resolve against the target, so the column is missing.
      // Applies to top-level fields (e.g. SET new_col = source.new_col) and nested fields
      // where the leaf is missing (e.g. SET addr.zip = source.addr.zip).
      case a @ Assignment(UnresolvedAttribute(fieldPath), _)
          if !containsColumn(merge.targetTable, fieldPath) =>
        Seq(TableChange.addColumn(fieldPath.toArray, a.value.dataType.asNullable))

      // Type mismatch on an existing column: the key is resolved but the source type differs.
      // For atomic types this produces an updateColumnType; for structs this recurses to
      // find nested additions or type changes (e.g. SET addr = source.addr where source.addr
      // has an extra field or a widened child type).
      case a if a.key.resolved && a.key.dataType != a.value.dataType =>
        ResolveSchemaEvolution.computeSchemaChanges(
          a.key.dataType,
          a.value.dataType,
          fieldPath = extractFieldPath(a.key, allowUnresolved = false),
          isByName = true,
          throwError = throwIncompatibleSchemasError(merge))

      // Types already match - no schema change needed.
      case _ => Seq.empty
    }.distinct
  }

  private def throwIncompatibleSchemasError(merge: MergeIntoTable): Nothing = {
    throw QueryExecutionErrors.failedToMergeIncompatibleSchemasError(
      merge.targetTable.schema,
      merge.sourceTable.schema)
  }

  // Schema evolution affects only fields referenced in MERGE INTO assignments.
  // Candidate assignments are those in which the key is a direct assignment from the value,
  // where the key is a (potentially missing) field in the target and the value is the
  // same-named field in the source.
  //
  // Explicit assignment examples:
  //   UPDATE SET target.a = source.a
  //   UPDATE SET target.nested.a = source.nested.a
  //   INSERT (a, nested.b) VALUES (source.a, source.nested.b)
  //
  // Star actions (UPDATE SET * / INSERT *) also qualify because they will be resolved to
  // per-column assignments, e.g.:
  //   UPDATE SET * => UPDATE SET target.a = source.a, target.b = source.b, ...
  //   INSERT *     => INSERT (a, b, ...) VALUES (source.a, source.b, ...)
  private def schemaEvolutionTriggeringAssignments(
      merge: MergeIntoTable): Seq[Assignment] = {
    val actions = merge.matchedActions ++ merge.notMatchedActions
    val assignments = actions.flatMap {
      case a: UpdateAction => a.assignments
      case a: InsertAction => a.assignments
      case _ => Seq.empty
    }
    assignments.filter(isSchemaEvolutionTrigger(_, merge.sourceTable))
  }

  private def extractFieldPath(expr: Expression, allowUnresolved: Boolean): Seq[String] = {
    expr match {
      case UnresolvedAttribute(nameParts) if allowUnresolved => nameParts
      case a: AttributeReference => Seq(a.name)
      case GetStructField(child, ordinal, nameOpt) =>
        extractFieldPath(child, allowUnresolved) :+ nameOpt.getOrElse(s"col$ordinal")
      case _ => Seq.empty
    }
  }

  private def containsColumn(table: LogicalPlan, fieldPath: Seq[String]): Boolean = {
    table.schema.findNestedField(fieldPath, resolver = SQLConf.get.resolver).isDefined
  }

  private def areSchemaEvolutionReady(
      assignments: Seq[Assignment],
      source: LogicalPlan): Boolean = {
    assignments.forall(assign => assign.resolved || isSchemaEvolutionTrigger(assign, source))
  }

  // Checks if an assignment key maps to the same-named source column, meaning the
  // assignment is a direct copy from source to target that may trigger schema evolution.
  //
  // Top-level example: UPDATE SET target.a = source.a
  //   key:   AttributeReference("a") or UnresolvedAttribute("a")
  //   value: AttributeReference("a") from source
  //
  // Nested example: UPDATE SET target.addr.city = source.addr.city
  //   key:   GetStructField(AttributeReference("addr"), ..., "city")
  //   value: GetStructField(AttributeReference("addr"), ..., "city") from source
  //
  // `references` contains only root attributes, so subsetOf(source.outputSet) works for both.
  private def isSchemaEvolutionTrigger(assignment: Assignment, source: LogicalPlan): Boolean = {
    assignment.value.resolved && {
      val keyPath = extractFieldPath(assignment.key, allowUnresolved = true)
      val valuePath = extractFieldPath(assignment.value, allowUnresolved = false)
      keyPath == valuePath && assignment.value.references.subsetOf(source.outputSet)
    }
  }
}

sealed abstract class MergeAction extends Expression with Unevaluable {
  def condition: Option[Expression]
  override def nullable: Boolean = false
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def children: Seq[Expression] = condition.toSeq
}

case class DeleteAction(condition: Option[Expression]) extends MergeAction {
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): DeleteAction =
    copy(condition = if (condition.isDefined) Some(newChildren(0)) else None)
}

case class UpdateAction(
    condition: Option[Expression],
    assignments: Seq[Assignment],
    fromStar: Boolean = false) extends MergeAction {
  override def children: Seq[Expression] = condition.toSeq ++ assignments

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): UpdateAction =
    copy(
      condition = if (condition.isDefined) Some(newChildren.head) else None,
      assignments = newChildren.takeRight(assignments.length).asInstanceOf[Seq[Assignment]])
}

case class UpdateStarAction(condition: Option[Expression]) extends MergeAction {
  override def children: Seq[Expression] = condition.toSeq
  override lazy val resolved = false
  override protected def withNewChildrenInternal(
    newChildren: IndexedSeq[Expression]): UpdateStarAction =
  copy(condition = if (condition.isDefined) Some(newChildren(0)) else None)
}

case class InsertAction(
    condition: Option[Expression],
    assignments: Seq[Assignment]) extends MergeAction {
  override def children: Seq[Expression] = condition.toSeq ++ assignments
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): InsertAction =
    copy(
      condition = if (condition.isDefined) Some(newChildren.head) else None,
      assignments = newChildren.takeRight(assignments.length).asInstanceOf[Seq[Assignment]])
}

case class InsertStarAction(condition: Option[Expression]) extends MergeAction {
  override def children: Seq[Expression] = condition.toSeq
  override lazy val resolved = false
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): InsertStarAction =
    copy(condition = if (condition.isDefined) Some(newChildren(0)) else None)
}

case class Assignment(key: Expression, value: Expression) extends Expression
  with Unevaluable with BinaryLike[Expression] {
  override def nullable: Boolean = false
  override def dataType: DataType = throw new UnresolvedException("nullable")
  override def left: Expression = key
  override def right: Expression = value
  override def sql: String = s"${key.sql} = ${value.sql}"
  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): Assignment = copy(key = newLeft, value = newRight)
}

/**
 * The output attributes of DSv2 write commands, which return the number of rows they affected.
 * Counts that Spark doesn't know are -1. Each call creates new attributes, or none if
 * `spark.sql.legacy.emptyV2WriteCommandOutput` is true.
 */
object V2CommandOutputs {
  private def commandOutput(output: => Seq[Attribute]): Seq[Attribute] = {
    if (SQLConf.get.getConf(SQLConf.LEGACY_EMPTY_V2_WRITE_COMMAND_OUTPUT)) {
      Nil
    } else {
      output
    }
  }

  def insertOutput: Seq[Attribute] = commandOutput(Seq(
    AttributeReference("num_affected_rows", LongType, nullable = false)(),
    AttributeReference("num_inserted_rows", LongType, nullable = false)()))

  def deleteOutput: Seq[Attribute] = commandOutput(Seq(
    AttributeReference("num_affected_rows", LongType, nullable = false)()))

  def updateOutput: Seq[Attribute] = commandOutput(Seq(
    AttributeReference("num_affected_rows", LongType, nullable = false)()))

  def mergeOutput: Seq[Attribute] = commandOutput(Seq(
    AttributeReference("num_affected_rows", LongType, nullable = false)(),
    AttributeReference("num_updated_rows", LongType, nullable = false)(),
    AttributeReference("num_deleted_rows", LongType, nullable = false)(),
    AttributeReference("num_inserted_rows", LongType, nullable = false)()))
}

/**
 * Marker trait for write operations that participate in a DSv2 transaction.
 *
 * Implementations are expected to target a DSv2 catalog backed by a
 * [[org.apache.spark.sql.connector.catalog.TransactionalCatalogPlugin]].
 */
trait TransactionalWrite extends LogicalPlan {
  def table: LogicalPlan
}

/**
 * The logical plan of the DROP TABLE command.
 *
 * If the `PURGE` option is set, the table catalog must remove table data by skipping the trash
 * even when the catalog has configured one. The option is applicable only for managed tables.
 *
 * The syntax of this command is:
 * {{{
 *     DROP TABLE [IF EXISTS] table [PURGE];
 * }}}
 */
case class DropTable(
    child: LogicalPlan,
    ifExists: Boolean,
    purge: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): DropTable =
    copy(child = newChild)
}

/**
 * The logical plan for no-op command handling non-existing table.
 */
case class NoopCommand(
    commandName: String,
    multipartIdentifier: Seq[String]) extends LeafCommand

/**
 * The logical plan of the ALTER [TABLE|VIEW] ... RENAME TO command.
 */
case class RenameTable(
    child: LogicalPlan,
    newName: Seq[String],
    isView: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): RenameTable =
    copy(child = newChild)
}

/**
 * The logical plan of the SHOW TABLES command.
 */
case class ShowTables(
    namespace: LogicalPlan,
    pattern: Option[String],
    override val output: Seq[Attribute] = ShowTables.getOutputAttrs) extends UnaryCommand {
  override def child: LogicalPlan = namespace
  override protected def withNewChildInternal(newChild: LogicalPlan): ShowTables =
    copy(namespace = newChild)
}

object ShowTables {
  def getOutputAttrs: Seq[Attribute] = Seq(
    AttributeReference("namespace", StringType, nullable = false)(),
    AttributeReference("tableName", StringType, nullable = false)(),
    AttributeReference("isTemporary", BooleanType, nullable = false)())
}

/**
 * The logical plan of the SHOW TABLE EXTENDED (without PARTITION) command.
 */
case class ShowTablesExtended(
    namespace: LogicalPlan,
    pattern: String,
    override val output: Seq[Attribute] = ShowTablesUtils.getOutputAttrs) extends UnaryCommand {
  override def child: LogicalPlan = namespace
  override protected def withNewChildInternal(newChild: LogicalPlan): ShowTablesExtended =
    copy(namespace = newChild)
}

object ShowTablesUtils {
  def getOutputAttrs: Seq[Attribute] = Seq(
    AttributeReference("namespace", StringType, nullable = false)(),
    AttributeReference("tableName", StringType, nullable = false)(),
    AttributeReference("isTemporary", BooleanType, nullable = false)(),
    AttributeReference("information", StringType, nullable = false)())
}

/**
 * The logical plan of the SHOW TABLE EXTENDED ... PARTITION ... command.
 */
case class ShowTablePartition(
    table: LogicalPlan,
    partitionSpec: PartitionSpec,
    override val output: Seq[Attribute] = ShowTablesUtils.getOutputAttrs)
  extends V2PartitionCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): ShowTablePartition =
    copy(table = newChild)
}

/**
 * The logical plan of the SHOW VIEWS command.
 *
 * Session-catalog targets fall back to v1 `ShowViewsCommand` via `ResolveSessionCatalog`.
 * v2 [[org.apache.spark.sql.connector.catalog.ViewCatalog]] catalogs are handled in
 * `DataSourceV2Strategy` (enumerates via
 * [[org.apache.spark.sql.connector.catalog.ViewCatalog#listViews]]). Non-ViewCatalog v2
 * catalogs are rejected up front in `ResolveSessionCatalog` with
 * `MISSING_CATALOG_ABILITY.VIEWS`.
 */
case class ShowViews(
    namespace: LogicalPlan,
    pattern: Option[String],
    override val output: Seq[Attribute] = ShowViews.getOutputAttrs) extends UnaryCommand {
  override def child: LogicalPlan = namespace
  override protected def withNewChildInternal(newChild: LogicalPlan): ShowViews =
    copy(namespace = newChild)
}

object ShowViews {
  def getOutputAttrs: Seq[Attribute] = Seq(
    AttributeReference("namespace", StringType, nullable = false)(),
    AttributeReference("viewName", StringType, nullable = false)(),
    AttributeReference("isTemporary", BooleanType, nullable = false)())
}

/**
 * The logical plan of the USE command.
 */
case class SetCatalogAndNamespace(child: LogicalPlan) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): SetCatalogAndNamespace = {
    copy(child = newChild)
  }
}

/**
 * The logical plan of the REFRESH TABLE command.
 */
case class RefreshTable(child: LogicalPlan) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): RefreshTable =
    copy(child = newChild)
}

/**
 * The logical plan of the SHOW TBLPROPERTIES command.
 */
case class ShowTableProperties(
    table: LogicalPlan,
    propertyKey: Option[String],
    override val output: Seq[Attribute] = ShowTableProperties.getOutputAttrs) extends UnaryCommand {
  override def child: LogicalPlan = table
  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(table = newChild)
}

object ShowTableProperties {
  def getOutputAttrs: Seq[Attribute] = Seq(
    AttributeReference("key", StringType, nullable = false)(),
    AttributeReference("value", StringType, nullable = false)())
}

/**
 * The logical plan that defines or changes the comment of an NAMESPACE for v2 catalogs.
 *
 * {{{
 *   COMMENT ON (DATABASE|SCHEMA|NAMESPACE) namespaceIdentifier IS ('text' | NULL)
 * }}}
 *
 * where the `text` is the new comment written as a string literal; or `NULL` to drop the comment.
 *
 */
case class CommentOnNamespace(child: LogicalPlan, comment: String) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): CommentOnNamespace =
    copy(child = newChild)
}

/**
 * The logical plan of the REFRESH FUNCTION command.
 */
case class RefreshFunction(child: LogicalPlan) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): RefreshFunction =
    copy(child = newChild)
}

/**
 * The logical plan of the DESCRIBE FUNCTION command.
 */
case class DescribeFunction(child: LogicalPlan, isExtended: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): DescribeFunction =
    copy(child = newChild)
}

/**
 * The logical plan of the CREATE FUNCTION command.
 */
case class CreateFunction(
    child: LogicalPlan,
    className: String,
    resources: Seq[FunctionResource],
    ifExists: Boolean,
    replace: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): CreateFunction =
    copy(child = newChild)
}

/**
 * The logical plan of the CREATE FUNCTION command for SQL Functions.
 */
case class CreateUserDefinedFunction(
    child: LogicalPlan,
    inputParamText: Option[String],
    returnTypeText: String,
    exprText: Option[String],
    queryText: Option[String],
    comment: Option[String],
    collation: Option[String],
    isDeterministic: Option[Boolean],
    containsSQL: Option[Boolean],
    language: RoutineLanguage,
    isTableFunc: Boolean,
    ignoreIfExists: Boolean,
    replace: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): CreateUserDefinedFunction =
    copy(child = newChild)
}

/**
 * The logical plan of the DROP FUNCTION command.
 */
case class DropFunction(
    child: LogicalPlan,
    ifExists: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): DropFunction =
    copy(child = newChild)
}

/**
 * The logical plan of CREATE PROCEDURE. Parameter metadata contains mode, default, and comment;
 * codeLiteral retains the original validated SQL body. Only invoker rights are supported.
 */
case class CreateProcedure(
    child: LogicalPlan,
    paramText: Option[String],
    paramSchema: Option[StructType],
    codeLiteral: Option[String],
    comment: Option[String],
    collation: Option[String],
    isDeterministic: Option[Boolean],
    language: RoutineLanguage,
    ignoreIfExists: Boolean,
    replace: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): CreateProcedure =
    copy(child = newChild)
}

/**
 * The logical plan of the DROP PROCEDURE command.
 */
case class DropProcedure(
    child: LogicalPlan,
    ifExists: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): DropProcedure =
    copy(child = newChild)
}

/**
 * The logical plan of the SHOW FUNCTIONS command.
 */
case class ShowFunctions(
    namespace: LogicalPlan,
    userScope: Boolean,
    systemScope: Boolean,
    pattern: Option[String],
    override val output: Seq[Attribute] = ShowFunctions.getOutputAttrs) extends UnaryCommand {
  override def child: LogicalPlan = namespace
  override protected def withNewChildInternal(newChild: LogicalPlan): ShowFunctions =
    copy(namespace = newChild)
}

object ShowFunctions {
  def getOutputAttrs: Seq[Attribute] = {
    Seq(AttributeReference("function", StringType, nullable = false)())
  }
}

/**
 * The logical plan of the ANALYZE TABLE command.
 */
case class AnalyzeTable(
    child: LogicalPlan,
    partitionSpec: Map[String, Option[String]],
    noScan: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): AnalyzeTable =
    copy(child = newChild)
}

/**
 * The logical plan of the ANALYZE TABLES command.
 */
case class AnalyzeTables(
    namespace: LogicalPlan,
    noScan: Boolean) extends UnaryCommand {
  override def child: LogicalPlan = namespace
  override protected def withNewChildInternal(newChild: LogicalPlan): AnalyzeTables =
    copy(namespace = newChild)
}

/**
 * The logical plan of the ANALYZE TABLE FOR COLUMNS command.
 */
case class AnalyzeColumn(
    child: LogicalPlan,
    columnNames: Option[Seq[String]],
    allColumns: Boolean) extends UnaryCommand {
  require(columnNames.isDefined ^ allColumns, "Parameter `columnNames` or `allColumns` are " +
    "mutually exclusive. Only one of them should be specified.")

  override protected def withNewChildInternal(newChild: LogicalPlan): AnalyzeColumn =
    copy(child = newChild)
}

/**
 * The logical plan of the ALTER TABLE ADD PARTITION command.
 *
 * The syntax of this command is:
 * {{{
 *     ALTER TABLE table ADD [IF NOT EXISTS]
 *                 PARTITION spec1 [LOCATION 'loc1'][, PARTITION spec2 [LOCATION 'loc2'], ...];
 * }}}
 */
case class AddPartitions(
    table: LogicalPlan,
    parts: Seq[PartitionSpec],
    ifNotExists: Boolean) extends V2PartitionCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): AddPartitions =
    copy(table = newChild)
}

/**
 * The logical plan of the ALTER TABLE DROP PARTITION command.
 * This may remove the data and metadata for this partition.
 *
 * If the `PURGE` option is set, the table catalog must remove partition data by skipping the trash
 * even when the catalog has configured one. The option is applicable only for managed tables.
 *
 * The syntax of this command is:
 * {{{
 *     ALTER TABLE table DROP [IF EXISTS] PARTITION spec1[, PARTITION spec2, ...] [PURGE];
 * }}}
 */
case class DropPartitions(
    table: LogicalPlan,
    parts: Seq[PartitionSpec],
    ifExists: Boolean,
    purge: Boolean) extends V2PartitionCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): DropPartitions =
    copy(table = newChild)
}

/**
 * The logical plan of the ALTER TABLE ... RENAME TO PARTITION command.
 */
case class RenamePartitions(
    table: LogicalPlan,
    from: PartitionSpec,
    to: PartitionSpec) extends V2PartitionCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): RenamePartitions =
    copy(table = newChild)
}

/**
 * The logical plan of the ALTER TABLE ... RECOVER PARTITIONS command.
 */
case class RecoverPartitions(child: LogicalPlan) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): RecoverPartitions =
    copy(child = newChild)
}

/**
 * The logical plan of the LOAD DATA INTO TABLE command.
 */
case class LoadData(
    child: LogicalPlan,
    path: String,
    isLocal: Boolean,
    isOverwrite: Boolean,
    partition: Option[TablePartitionSpec]) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): LoadData =
    copy(child = newChild)
}

/**
 * The logical plan of the SHOW CREATE TABLE command.
 */
case class ShowCreateTable(
    child: LogicalPlan,
    asSerde: Boolean = false,
    override val output: Seq[Attribute] = ShowCreateTable.getoutputAttrs) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): ShowCreateTable =
    copy(child = newChild)
}

object ShowCreateTable {
  def getoutputAttrs: Seq[Attribute] = {
    Seq(AttributeReference("createtab_stmt", StringType, nullable = false)())
  }
}

/**
 * The logical plan of the SHOW COLUMN command.
 */
case class ShowColumns(
    child: LogicalPlan,
    namespace: Option[Seq[String]],
    override val output: Seq[Attribute] = ShowColumns.getOutputAttrs) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): ShowColumns =
    copy(child = newChild)
}

object ShowColumns {
  def getOutputAttrs: Seq[Attribute] = {
    Seq(AttributeReference("col_name", StringType, nullable = false)())
  }
}

/**
 * The logical plan of the TRUNCATE TABLE command.
 */
case class TruncateTable(table: LogicalPlan) extends UnaryCommand {
  override def child: LogicalPlan = table
  override protected def withNewChildInternal(newChild: LogicalPlan): TruncateTable =
    copy(table = newChild)
}

/**
 * The logical plan of the TRUNCATE TABLE ... PARTITION command.
 */
case class TruncatePartition(
    table: LogicalPlan,
    partitionSpec: PartitionSpec) extends V2PartitionCommand {
  override def allowPartialPartitionSpec: Boolean = true
  override protected def withNewChildInternal(newChild: LogicalPlan): TruncatePartition =
    copy(table = newChild)
}

/**
 * The logical plan of the SHOW PARTITIONS command.
 */
case class ShowPartitions(
    table: LogicalPlan,
    pattern: Option[PartitionSpec],
    override val output: Seq[Attribute] = ShowPartitions.getOutputAttrs)
  extends V2PartitionCommand {
  override def allowPartialPartitionSpec: Boolean = true
  override protected def withNewChildInternal(newChild: LogicalPlan): ShowPartitions =
    copy(table = newChild)
}

object ShowPartitions {
  def getOutputAttrs: Seq[Attribute] = {
    Seq(AttributeReference("partition", StringType, nullable = false)())
  }
}

/**
 * The logical plan of the DROP VIEW command.
 */
case class DropView(
    child: LogicalPlan,
    ifExists: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): DropView =
    copy(child = newChild)
}

/**
 * The logical plan of the MSCK REPAIR TABLE command.
 */
case class RepairTable(
    child: LogicalPlan,
    enableAddPartitions: Boolean,
    enableDropPartitions: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): RepairTable =
    copy(child = newChild)
}

/**
 * The logical plan of the ALTER VIEW ... AS command.
 *
 * Extends [[AnalysisOnlyCommand]] so [[Analyzer.HandleSpecialCommand]] captures
 * `referredTempFunctions` from [[AnalysisContext]]; this list is needed by
 * [[CheckViewReferences]] and by the v2 execs when the target is a non-session catalog.
 * Session-catalog targets are still rewritten to [[AlterViewAsCommand]] by
 * `ResolveSessionCatalog` and the captured value is dropped there (the v1 command re-captures).
 */
case class AlterViewAs(
    child: LogicalPlan,
    originalText: String,
    query: LogicalPlan,
    isAnalyzed: Boolean = false,
    referredTempFunctions: Seq[String] = Seq.empty,
    referredTempVariablesUnderIdentifier: Seq[Seq[String]] = Seq.empty)
  extends Command with AnalysisOnlyCommand with CTEInChildren with DefinesView {

  override def childrenToAnalyze: Seq[LogicalPlan] = Seq(child, query)

  override def markAsAnalyzed(analysisContext: AnalysisContext): LogicalPlan = copy(
    isAnalyzed = true,
    referredTempFunctions = analysisContext.referredTempFunctionNames.toSeq,
    referredTempVariablesUnderIdentifier =
      analysisContext.referredTempVariableNamesUnderIdentifier.toSeq)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[LogicalPlan]): LogicalPlan = {
    assert(!isAnalyzed)
    newChildren match {
      case Seq(newChild, newQuery) =>
        copy(child = newChild, query = newQuery)
      case others =>
        throw new SparkIllegalArgumentException(
          errorClass = "_LEGACY_ERROR_TEMP_3218",
          messageParameters = Map("others" -> others.toString()))
    }
  }

  override def withCTEDefs(cteDefs: Seq[CTERelationDef]): LogicalPlan = {
    copy(query = WithCTE(query, cteDefs))
  }
}

/**
 * The logical plan of the ALTER VIEW ... WITH SCHEMA command.
 */
case class AlterViewSchemaBinding(
    child: LogicalPlan,
    viewSchemaMode: ViewSchemaMode)
  extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}

/**
 * The logical plan of the CREATE VIEW ... command.
 *
 * Extends [[AnalysisOnlyCommand]] so that [[Analyzer.HandleSpecialCommand]] captures
 * `referredTempFunctions` from the [[AnalysisContext]] after the child query is analyzed;
 * this list is needed for `verifyTemporaryObjectsNotExists`-style checks on downstream
 * execution paths.
 */
case class CreateView(
    child: LogicalPlan,
    userSpecifiedColumns: Seq[(String, Option[String])],
    comment: Option[String],
    collation: Option[String],
    properties: Map[String, String],
    originalText: Option[String],
    query: LogicalPlan,
    allowExisting: Boolean,
    replace: Boolean,
    viewSchemaMode: ViewSchemaMode,
    isAnalyzed: Boolean = false,
    referredTempFunctions: Seq[String] = Seq.empty,
    referredTempVariablesUnderIdentifier: Seq[Seq[String]] = Seq.empty)
  extends Command with AnalysisOnlyCommand with CTEInChildren with DefinesView {

  override def childrenToAnalyze: Seq[LogicalPlan] = Seq(child, query)

  override def markAsAnalyzed(analysisContext: AnalysisContext): LogicalPlan = copy(
    isAnalyzed = true,
    referredTempFunctions = analysisContext.referredTempFunctionNames.toSeq,
    referredTempVariablesUnderIdentifier =
      analysisContext.referredTempVariableNamesUnderIdentifier.toSeq)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[LogicalPlan]): LogicalPlan = {
    assert(!isAnalyzed)
    newChildren match {
      case Seq(newChild, newQuery) =>
        copy(child = newChild, query = newQuery)
      case others =>
        throw new SparkIllegalArgumentException(
          errorClass = "_LEGACY_ERROR_TEMP_3218",
          messageParameters = Map("others" -> others.toString()))
    }
  }

  override def withCTEDefs(cteDefs: Seq[CTERelationDef]): LogicalPlan = {
    copy(query = WithCTE(query, cteDefs))
  }
}

/**
 * Used to apply ApplyDefaultCollation to CreateViewCommand
 */
trait CreateTempView {
  val collation: Option[String]
}

/**
 * The logical plan of the ALTER VIEW ... SET TBLPROPERTIES command.
 */
case class SetViewProperties(
    child: LogicalPlan,
    properties: Map[String, String]) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): SetViewProperties =
    copy(child = newChild)
}

/**
 * The logical plan of the ALTER VIEW ... UNSET TBLPROPERTIES command.
 */
case class UnsetViewProperties(
    child: LogicalPlan,
    propertyKeys: Seq[String],
    ifExists: Boolean) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): UnsetViewProperties =
    copy(child = newChild)
}

/**
 * The logical plan of the ALTER TABLE ... SET [SERDE|SERDEPROPERTIES] command.
 */
case class SetTableSerDeProperties(
    child: LogicalPlan,
    serdeClassName: Option[String],
    serdeProperties: Option[Map[String, String]],
    partitionSpec: Option[TablePartitionSpec]) extends UnaryCommand {
  override protected def withNewChildInternal(newChild: LogicalPlan): SetTableSerDeProperties =
    copy(child = newChild)
}

/**
 * The logical plan of the CACHE TABLE command.
 */
case class CacheTable(
    table: LogicalPlan,
    multipartIdentifier: Seq[String],
    isLazy: Boolean,
    options: Map[String, String],
    isAnalyzed: Boolean = false) extends AnalysisOnlyCommand {
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[LogicalPlan]): CacheTable = {
    assert(!isAnalyzed)
    copy(table = newChildren.head)
  }

  override def childrenToAnalyze: Seq[LogicalPlan] = table :: Nil

  override def markAsAnalyzed(ac: AnalysisContext): LogicalPlan = copy(isAnalyzed = true)
}

/**
 * The logical plan of the CACHE TABLE ... AS SELECT command.
 */
case class CacheTableAsSelect(
    tempViewName: Expression,
    plan: LogicalPlan,
    originalText: String,
    isLazy: Boolean,
    options: Map[String, String],
    isAnalyzed: Boolean = false,
    referredTempFunctions: Seq[String] = Seq.empty,
    referredTempVariablesUnderIdentifier: Seq[Seq[String]] = Seq.empty)
  extends AnalysisOnlyCommand with CTEInChildren with DefinesView {

  /**
   * Returns the temp view name string. Must only be called after analysis, when `tempViewName`
   * has been resolved to a non-null string `Literal`. `CheckAnalysis` enforces this invariant.
   */
  def tempViewNameString: String = tempViewName match {
    case Literal(value, _: StringType) if value != null => value.toString
    case other =>
      throw SparkException.internalError(
        "CacheTableAsSelect.tempViewName must be a non-null string literal after analysis, " +
          s"but got: ${other.sql}")
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[LogicalPlan]): CacheTableAsSelect = {
    assert(!isAnalyzed)
    copy(plan = newChildren.head)
  }

  override def childrenToAnalyze: Seq[LogicalPlan] = plan :: Nil

  override def markAsAnalyzed(ac: AnalysisContext): LogicalPlan = {
    copy(
      isAnalyzed = true,
      // Collect the referred temporary functions from AnalysisContext
      referredTempFunctions = ac.referredTempFunctionNames.toSeq,
      // Collect the temporary variables read via an IDENTIFIER clause in the SELECT body, so the
      // text-backed temporary view stays resolvable when re-analyzed on read.
      referredTempVariablesUnderIdentifier = ac.referredTempVariableNamesUnderIdentifier.toSeq)
  }

  override def withCTEDefs(cteDefs: Seq[CTERelationDef]): LogicalPlan = {
    copy(plan = WithCTE(plan, cteDefs))
  }
}

/**
 * The logical plan of the UNCACHE TABLE command.
 */
case class UncacheTable(
    table: LogicalPlan,
    ifExists: Boolean,
    isAnalyzed: Boolean = false) extends AnalysisOnlyCommand {
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[LogicalPlan]): UncacheTable = {
    assert(!isAnalyzed)
    copy(table = newChildren.head)
  }

  override def childrenToAnalyze: Seq[LogicalPlan] = table :: Nil

  override def markAsAnalyzed(ac: AnalysisContext): LogicalPlan = copy(isAnalyzed = true)
}

/**
 * The logical plan of the CREATE INDEX command.
 */
case class CreateIndex(
    table: LogicalPlan,
    indexName: String,
    indexType: String,
    ignoreIfExists: Boolean,
    columns: Seq[(FieldName, Map[String, String])],
    properties: Map[String, String]) extends UnaryCommand {
  override def child: LogicalPlan = table
  override lazy val resolved: Boolean = table.resolved && columns.forall(_._1.resolved)
  override protected def withNewChildInternal(newChild: LogicalPlan): CreateIndex =
    copy(table = newChild)
}

/**
 * The logical plan of the DROP INDEX command.
 */
case class DropIndex(
    table: LogicalPlan,
    indexName: String,
    ignoreIfNotExists: Boolean) extends UnaryCommand {
  override def child: LogicalPlan = table
  override protected def withNewChildInternal(newChild: LogicalPlan): DropIndex =
    copy(table = newChild)
}

trait TableSpecBase {
  def properties: Map[String, String]
  def provider: Option[String]
  def location: Option[String]
  def comment: Option[String]
  def collation: Option[String]
  def serde: Option[SerdeInfo]
  def external: Boolean
}

case class UnresolvedTableSpec(
    properties: Map[String, String],
    provider: Option[String],
    optionExpression: OptionList,
    location: Option[String],
    comment: Option[String],
    collation: Option[String],
    serde: Option[SerdeInfo],
    external: Boolean,
    constraints: Seq[TableConstraint])
  extends Expression with Unevaluable with TableSpecBase {

  override def dataType: DataType =
    throw new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_3113")

  override def simpleString(maxFields: Int): String = {
    this.copy(properties = Utils.redact(properties).toMap).toString
  }

  override def nullable: Boolean = true

  override def children: Seq[Expression] = optionExpression +: constraints

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): Expression = {
    copy(
      optionExpression = newChildren.head.asInstanceOf[OptionList],
      constraints = newChildren.tail.asInstanceOf[Seq[TableConstraint]])
  }
}

/**
 * This contains the expressions in an OPTIONS list. We store it alongside anywhere the above
 * UnresolvedTableSpec lives. We use a separate object so that tree traversals in analyzer rules can
 * descend into the child expressions naturally without extra treatment.
 */
case class OptionList(options: Seq[(String, Expression)])
  extends Expression with Unevaluable {
  override def nullable: Boolean = true
  override def dataType: DataType = MapType(StringType, StringType)
  override def children: Seq[Expression] = options.map(_._2)
  override lazy val resolved: Boolean = options.map(_._2).forall(_.resolved)

  override protected def withNewChildrenInternal(
    newChildren: IndexedSeq[Expression]): Expression = {
    assert(options.length == newChildren.length)
    val newOptions = options.zip(newChildren).map {
      case ((key: String, _), newChild: Expression) =>
        (key, newChild)
    }
    OptionList(newOptions)
  }
}

case class TableSpec(
    properties: Map[String, String],
    provider: Option[String],
    options: Map[String, String],
    location: Option[String],
    comment: Option[String],
    collation: Option[String],
    serde: Option[SerdeInfo],
    external: Boolean,
    constraints: Seq[Constraint] = Seq.empty) extends TableSpecBase {
  def withNewLocation(newLocation: Option[String]): TableSpec = {
    TableSpec(properties, provider, options, newLocation,
      comment, collation, serde, external, constraints)
  }
}

/**
 * The logical plan of the DECLARE [OR REPLACE] TEMPORARY VARIABLE command.
 *
 * @param isTypeInferred whether the variable has no declared type, but gets the one of its default
 */
case class CreateVariable(
    names: Seq[LogicalPlan],
    defaultExpr: DefaultValueExpression,
    replace: Boolean,
    isTypeInferred: Boolean) extends Command with SupportsSubquery {
  override def children: Seq[LogicalPlan] = names
  override protected def stringArgs: Iterator[Any] = Iterator(names, defaultExpr, replace)

  /**
   * The type of the variables. A declared type is used as it is.
   *
   * The type comes from the analyzed default. The optimizer can remove its cast to the declared
   * type if that only changes nullability, for example `CAST(array(rand()) AS ARRAY<DOUBLE>)`.
   */
  def variableType: DataType = {
    val dataType = defaultExpr.analyzedChild.getOrElse(defaultExpr.child).dataType
    if (isTypeInferred) CreateVariable.inferredType(dataType) else dataType
  }

  override def withNewChildrenInternal(newChildren: IndexedSeq[LogicalPlan]): LogicalPlan = {
    assert(newChildren.size == names.size, "Incorrect number of children")
    copy(names = newChildren)
  }
}

object CreateVariable {
  /**
   * The type of a variable that has no declared type, but gets the one of a value. Unless
   * spark.sql.legacy.keepNestedNotNullInInferredVariableType is true, all fields, array elements
   * and map values are nullable: that this value has no NULL there does not mean that a value
   * assigned later has none. If it is true, the type of the value is kept with its NOT NULL
   * positions, and assigning a NULL to one of them fails.
   */
  def inferredType(valueType: DataType): DataType = {
    if (SQLConf.get.getConf(SQLConf.LEGACY_KEEP_NESTED_NOT_NULL_IN_INFERRED_VARIABLE_TYPE)) {
      valueType
    } else {
      valueType.asNullable
    }
  }
}

/**
 * The logical plan of the DROP TEMPORARY VARIABLE command.
 */
case class DropVariable(
    name: LogicalPlan,
    ifExists: Boolean) extends UnaryCommand {
  override def child: LogicalPlan = name
  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(name = newChild)
}

/**
 * The logical plan of the SET VARIABLE command.
 */
case class SetVariable(
    targetVariables: Seq[Expression],
    sourceQuery: LogicalPlan)
  extends UnaryCommand {
  override def child: LogicalPlan = sourceQuery
  override protected def withNewChildInternal(newChild: LogicalPlan): SetVariable =
    copy(sourceQuery = newChild)
}

/**
 * The logical plan of an EXECUTE IMMEDIATE command payload. It supervises the already-analyzed
 * inner command in a non-child slot; it does not execute it. Keeping the payload out of the
 * children keeps it off the eager-command path and gives EXPLAIN a stable node. Execution happens
 * only when this node is planned to `ExecuteImmediateExec`, the sole executor of the payload. The
 * payload is surfaced via [[innerChildren]] so EXPLAIN still shows it.
 */
case class ExecuteImmediateCommand(sourceStatement: LogicalPlan) extends LeafCommand {
  override def output: Seq[Attribute] = sourceStatement.output
  override def innerChildren: Seq[QueryPlan[_]] = Seq(sourceStatement)
}

/**
 * The logical plan of the DECLARE CURSOR statement.
 *
 * The queryText is stored to support both parameterized and non-parameterized cursors.
 * The query is parsed and analyzed when the cursor is declared at execution time.
 *
 * @param cursorName Name of the cursor
 * @param queryText The original SQL text of the query (preserves parameter markers)
 * @param asensitive Whether the cursor is ASENSITIVE or INSENSITIVE
 */
case class DeclareCursor(
    cursorName: String,
    queryText: String,
    asensitive: Boolean = true) extends LeafCommand

/**
 * The logical plan of the OPEN cursor command.
 *
 * @param cursor Cursor reference (UnresolvedCursor during parsing,
 *               CursorReference after analysis)
 * @param args Parameter expressions from USING clause
 * @param paramNames Parameter names extracted from Alias at parse time
 *                   (empty string for positional parameters)
 */
case class OpenCursor(
    cursor: Expression,
    args: Seq[Expression] = Seq.empty,
    paramNames: Seq[String] = Seq.empty) extends LeafCommand

/**
 * The logical plan of the FETCH cursor command.
 *
 * @param cursor Cursor reference (UnresolvedCursor during parsing, CursorReference after analysis)
 * @param targetVariables Target variables to fetch into
 */
case class FetchCursor(
    cursor: Expression,
    targetVariables: Seq[Expression]) extends LeafCommand

/**
 * The logical plan of the CLOSE cursor command.
 *
 * @param cursor Cursor reference (UnresolvedCursor during parsing, CursorReference after analysis)
 */
case class CloseCursor(cursor: Expression) extends LeafCommand


/**
 * The logical plan of the CALL statement.
 *
 * @param scalarWritebackTargets Caller variables for scalar OUT/INOUT parameters, in declaration
 *                               order and independent of argument coercion.
 */
case class Call(
    procedure: LogicalPlan,
    args: Seq[Expression],
    execute: Boolean = true,
    scalarWritebackTargets: Seq[Option[ScalarWritebackTarget]] = Nil)
  extends UnaryNode with SupportsNonDeterministicExpression {

  override def output: Seq[Attribute] = Nil

  override def child: LogicalPlan = procedure

  final override val nodePatterns: Seq[TreePattern] = Seq(CALL)

  /**
   * Whether `BindProcedures` has bound the procedure and rearranged the arguments to match its
   * parameters.
   */
  def bound: Boolean = procedure.isInstanceOf[BoundProcedureReference]

  // Lets a CALL that is not invoked, such as under EXPLAIN, pass analysis with a nondeterministic
  // argument.
  override def allowNonDeterministicExpression: Boolean = true

  def checkArgTypes(): TypeCheckResult = {
    require(resolved && bound, "can check arg types only after resolution and binding")

    val params = procedure match {
      case p: BoundProcedureReference => p.parameters
    }
    require(args.length == params.length, "number of args and params must match after binding")

    // A string input of a SQL procedure takes the declared string type of the parameter, whatever
    // its own collation is. Only its bytes are passed, so any string type is accepted for a plain
    // string parameter. A CHAR or VARCHAR parameter also checks the length of the input.
    val sqlProcedure = procedure.isInstanceOf[ResolvedBoundSQLProcedure]
    args.zip(params).zipWithIndex.collectFirst {
      case ((arg, param), idx)
          if param.mode() != ProcedureParameter.Mode.OUT &&
            !UpCastRule.onlyWidensNullability(arg.dataType, param.dataType) &&
            !(sqlProcedure && arg.dataType.isInstanceOf[StringType] &&
              (param.dataType match {
                case st: StringType => StringHelper.isPlainString(st)
                case _ => false
              })) =>
        DataTypeMismatch(
          errorSubClass = "UNEXPECTED_INPUT_TYPE",
          messageParameters = Map(
            "paramIndex" -> ordinalNumber(idx),
            "requiredType" -> toSQLType(param.dataType),
            "inputSql" -> toSQLExpr(arg),
            "inputType" -> toSQLType(arg.dataType)))
    }.getOrElse(TypeCheckSuccess)
  }

  override def simpleString(maxFields: Int): String = {
    procedure match {
      case p: ProcedureReference =>
        simpleString(V2TableUtil.toQualifiedName(p.catalog, p.ident), maxFields)
      case ResolvedSQLProcedure(catalog, ident, _) =>
        simpleString(V2TableUtil.toQualifiedName(catalog, ident), maxFields)
      case p: ResolvedBoundSQLProcedure =>
        simpleString(V2TableUtil.toQualifiedName(p.catalog, p.ident), maxFields)
      case UnresolvedProcedure(nameParts) =>
        val name = nameParts.quoted
        simpleString(name, maxFields)
      case _ =>
        super.simpleString(maxFields)
    }
  }

  private def simpleString(name: String, maxFields: Int): String = {
    val argsString = truncatedString(args, ", ", maxFields)
    s"Call $name($argsString)"
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): Call =
    copy(procedure = newChild)
}

/** Resolved caller variable that receives a scalar OUT/INOUT value after CALL. */
case class ScalarWritebackTarget(variable: VariableReference)

object Call {
  /** Returns a bare variable after removing the alias introduced by variable resolution. */
  def scalarWritebackVariable(arg: Expression): Option[VariableReference] = arg match {
    case variable: VariableReference => Some(variable)
    case Alias(variable: VariableReference, _) => Some(variable)
    case _ => None
  }

  def scalarWritebackArgMismatch(
      index: Int,
      arg: Expression,
      param: ProcedureParameter): DataTypeMismatch = {
    val fragment = for {
      text <- arg.origin.sqlText
      start <- arg.origin.startIndex
      stop <- arg.origin.stopIndex
      if start >= 0 && stop >= start && stop < text.length
    } yield text.substring(start, stop + 1)
    DataTypeMismatch(
      errorSubClass = "SCALAR_WRITEBACK_ARG_NOT_VARIABLE",
      messageParameters = Map(
        "paramIndex" -> ordinalNumber(index),
        "paramName" -> param.name(),
        "inputSql" -> fragment.map(sql => "\"" + sql + "\"").getOrElse(toSQLExpr(arg))))
  }
}

/**
 * Command parsed from `CREATE FLOW ...` SQL syntax. This command serves as a logical
 * representation of the matching SQL syntax and cannot be executed. Instead, it is interpreted by
 * the pipelines submodule during a pipeline execution
 *
 * @param name the name of this flow
 * @param flowOperation the logical plan of the actual transformation this flow should execute
 * @param comment an optional comment describing this flow
 */
case class CreateFlowCommand(
    name: LogicalPlan,
    flowOperation: LogicalPlan,
    comment: Option[String]
) extends BinaryCommand {
  override def left: LogicalPlan = name
  override def right: LogicalPlan = flowOperation

  override protected def withNewChildrenInternal(
     newLeft: LogicalPlan, newRight: LogicalPlan): LogicalPlan =
    copy(name = newLeft, flowOperation = newRight)
}
