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

import java.util.Locale

import scala.collection.mutable

import org.apache.spark.sql.catalyst.{AliasIdentifier, InternalRow, SQLConfHelper}
import org.apache.spark.sql.catalyst.analysis.{Analyzer, AnsiStringPromotionTypeCoercion, AnsiTypeCoercion, MultiInstanceRelation, Resolver, TypeCoercion, TypeCoercionBase, UnresolvedException, UnresolvedUnaryNode, WidenStatefulOpNullability}
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable}
import org.apache.spark.sql.catalyst.catalog.CatalogTable.VIEW_STORING_ANALYZED_PLAN
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, TypedImperativeAggregate}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.plans._
import org.apache.spark.sql.catalyst.plans.physical.{HashPartitioning, Partitioning, RangePartitioning, RoundRobinPartitioning, ShufflePartitionIdPassThrough, SinglePartition}
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.collection.Utils
import org.apache.spark.util.random.RandomSampler

/**
 * When planning take() or collect() operations, this special node is inserted at the top of
 * the logical plan before invoking the query planner.
 *
 * Rules can pattern-match on this node in order to apply transformations that only take effect
 * at the top of the logical query plan.
 */
case class ReturnAnswer(child: LogicalPlan) extends UnaryNode {
  override def maxRows: Option[Long] = child.maxRows
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): ReturnAnswer =
    copy(child = newChild)
}

/**
 * This node is inserted at the top of a subquery when it is optimized. This makes sure we can
 * recognize a subquery as such, and it allows us to write subquery aware transformations.
 *
 * @param correlated flag that indicates the subquery is correlated, and will be rewritten into a
 *                   join during analysis.
 */
case class Subquery(child: LogicalPlan, correlated: Boolean) extends OrderPreservingUnaryNode {
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): Subquery =
    copy(child = newChild)
}

object Subquery {
  def fromExpression(s: SubqueryExpression): Subquery =
    Subquery(s.plan, SubqueryExpression.hasCorrelatedSubquery(s))
}

case class Project(projectList: Seq[NamedExpression], child: LogicalPlan)
    extends OrderPreservingUnaryNode {
  override def output: Seq[Attribute] = projectList.map(_.toAttribute)
  override protected def outputExpressions: Seq[NamedExpression] = projectList
  override def maxRows: Option[Long] = child.maxRows
  override def maxRowsPerPartition: Option[Long] = child.maxRowsPerPartition

  final override val nodePatterns: Seq[TreePattern] = Seq(PROJECT)

  override lazy val resolved: Boolean = {
    val hasSpecialExpressions = projectList.exists ( _.collect {
        case agg: AggregateExpression => agg
        case generator: Generator => generator
        case window: WindowExpression => window
      }.nonEmpty
    )

    expressions.forall(_.resolved) && childrenResolved && !hasSpecialExpressions
  }

  override protected def doCanonicalize(): LogicalPlan = {
    // During canonicalization, the name and exprId of Alias and Attributes will be
    // erased and normalized. If the Project only changes name and exprId, then it
    // can be striped as it doesn't change the semantic.
    val noSemanticChange = projectList.length == child.output.length &&
      projectList.zip(child.output).forall {
        case (alias: Alias, attr) =>
          alias.qualifier.isEmpty &&
            alias.metadata == attr.metadata &&
            alias.child.semanticEquals(attr)
        case (attr1: Attribute, attr2) => attr1.semanticEquals(attr2)
        case _ => false
      }
    if (noSemanticChange) child.canonicalized else super.doCanonicalize()
  }

  override lazy val validConstraints: ExpressionSet =
    getAllValidConstraints(projectList)

  override def metadataOutput: Seq[Attribute] =
    getTagValue(Project.hiddenOutputTag).getOrElse(child.metadataOutput)

  override protected def withNewChildInternal(newChild: LogicalPlan): Project =
    copy(child = newChild)
}

object Project {
  val hiddenOutputTag: TreeNodeTag[Seq[Attribute]] = TreeNodeTag[Seq[Attribute]]("hidden_output")

  def matchSchema(plan: LogicalPlan, schema: StructType, conf: SQLConf): Project = {
    matchSchema(plan, schema, conf, allowTimePrecisionNarrowing = false)
  }

  private[sql] def matchSchema(
      plan: LogicalPlan,
      schema: StructType,
      conf: SQLConf,
      allowTimePrecisionNarrowing: Boolean): Project = {
    assert(plan.resolved)
    val projectList = reorderFields(
      plan.output.map(a => (a.name, a)),
      schema.fields.toImmutableArraySeq,
      Nil,
      conf,
      allowTimePrecisionNarrowing)
    Project(projectList, plan)
  }

  private def reconcileColumnType(
      col: Expression,
      columnPath: Seq[String],
      dt: DataType,
      nullable: Boolean,
      conf: SQLConf,
      allowTimePrecisionNarrowing: Boolean): Expression = {
    if (col.nullable && !nullable) {
      throw QueryCompilationErrors.nullableColumnOrFieldError(columnPath)
    }
    (col.dataType, dt) match {
      case (StructType(fields), expected: StructType) =>
        val newFields = reorderFields(
          fields.zipWithIndex.map { case (f, index) =>
            if (col.nullable) {
              (f.name, GetStructField(KnownNotNull(col), index))
            } else {
              (f.name, GetStructField(col, index))
            }
          }.toImmutableArraySeq,
          expected.fields.toImmutableArraySeq,
          columnPath,
          conf,
          allowTimePrecisionNarrowing)
        if (col.nullable) {
          If(IsNull(col), Literal(null, dt), CreateStruct(newFields))
        } else {
          CreateStruct(newFields)
        }

      case (ArrayType(et, containsNull), expected: ArrayType) =>
        if (containsNull & !expected.containsNull) {
          throw QueryCompilationErrors.notNullConstraintViolationArrayElementError(columnPath)
        }
        val param = NamedLambdaVariable("x", et, containsNull)
        val reconciledElement = reconcileColumnType(
          param, columnPath :+ "element", expected.elementType,
          expected.containsNull, conf, allowTimePrecisionNarrowing)
        val func = LambdaFunction(reconciledElement, Seq(param))
        ArrayTransform(col, func)

      case (MapType(kt, vt, valueContainsNull), expected: MapType) =>
        if (valueContainsNull & !expected.valueContainsNull) {
          throw QueryCompilationErrors.notNullConstraintViolationMapValueError(columnPath)
        }
        val keyParam = NamedLambdaVariable("key", kt, nullable = false)
        val valueParam = NamedLambdaVariable("value", vt, valueContainsNull)
        val reconciledKey = reconcileColumnType(
          keyParam, columnPath :+ "key", expected.keyType, false, conf, allowTimePrecisionNarrowing)
        val reconciledValue = reconcileColumnType(
          valueParam, columnPath :+ "value", expected.valueType,
          expected.valueContainsNull, conf, allowTimePrecisionNarrowing)
        val keyFunc = LambdaFunction(reconciledKey, Seq(keyParam))
        val valueFunc = LambdaFunction(reconciledValue, Seq(valueParam))
        val newKeys = ArrayTransform(MapKeys(col), keyFunc)
        val newValues = ArrayTransform(MapValues(col), valueFunc)
        MapFromArrays(newKeys, newValues)

      case (from: TimeType, to: TimeType)
          if allowTimePrecisionNarrowing && from.precision > to.precision =>
        storeAssignCast(col, from, to, conf)

      case (other, target) =>
        if (other == target) {
          col
        } else if (Cast.canANSIStoreAssign(other, target)) {
          storeAssignCast(col, other, target, conf)
        } else {
          throw QueryCompilationErrors.invalidColumnOrFieldDataTypeError(columnPath, other, target)
        }
    }
  }

  /**
   * Cast `col` for ANSI store assignment without using character-to-character CAST
   * truncation (ISO 6.13).
   *
   * For CHAR/VARCHAR targets the plan is Cast to unconstrained STRING, then
   * `stringLengthCheck` (write-side overflow). Avoid replaceCharVarcharWithString
   * so first-class types stay CHAR/VARCHAR.
   */
  private def storeAssignCast(
      col: Expression,
      other: DataType,
      target: DataType,
      conf: SQLConf): Expression = {
    val (castTarget, lengthCheckType) = target match {
      case c: CharType => (c.toStringType, Some(c: DataType))
      case v: VarcharType => (v.toStringType, Some(v: DataType))
      case otherType => (otherType, None)
    }
    val casted = if (other == castTarget) {
      col
    } else {
      Cast(col, castTarget, Option(conf.sessionLocalTimeZone), ansiEnabled = true)
    }
    lengthCheckType match {
      case Some(dt) if CharVarcharUtils.shouldApplyWriteSideLengthCheck(conf) =>
        CharVarcharUtils.stringLengthCheck(casted, dt)
      case _ =>
        casted
    }
  }

  private def reorderFields(
      fields: Seq[(String, Expression)],
      expected: Seq[StructField],
      columnPath: Seq[String],
      conf: SQLConf,
      allowTimePrecisionNarrowing: Boolean): Seq[NamedExpression] = {
    expected.map { f =>
      val matched = fields.filter(field => conf.resolver(field._1, f.name))
      if (matched.isEmpty) {
        if (f.nullable) {
          val columnExpr = Literal.create(null, f.dataType)
          // Fill nullable missing new column with null value.
          createNewColumn(columnExpr, f.name, f.metadata, Metadata.empty)
        } else {
          if (columnPath.isEmpty) {
            val candidates = fields.map(field => Seq(field._1))
            val orderedCandidates =
              StringUtils.orderSuggestedIdentifiersBySimilarity(f.name, candidates)
            throw QueryCompilationErrors.unresolvedColumnError(f.name, orderedCandidates)
          } else {
            throw QueryCompilationErrors.unresolvedFieldError(f.name, columnPath, fields.map(_._1))
          }
        }
      } else if (matched.length > 1) {
        throw QueryCompilationErrors.ambiguousColumnOrFieldError(
          columnPath :+ f.name, matched.length)
      } else {
        val columnExpr = matched.head._2
        val originalMetadata = columnExpr match {
          case ne: NamedExpression => ne.metadata
          case g: GetStructField => g.childSchema(g.ordinal).metadata
          case _ => Metadata.empty
        }

        val newColumnPath = columnPath :+ matched.head._1
        val newColumnExpr = reconcileColumnType(
          columnExpr, newColumnPath, f.dataType, f.nullable, conf, allowTimePrecisionNarrowing)
        createNewColumn(newColumnExpr, f.name, f.metadata, originalMetadata)
      }
    }
  }

  private def createNewColumn(
      col: Expression,
      name: String,
      newMetadata: Metadata,
      originalMetadata: Metadata): NamedExpression = {
    val metadata = new MetadataBuilder()
      .withMetadata(originalMetadata)
      .withMetadata(newMetadata)
      .build()

    col match {
      case a: Attribute => a.withName(name).withMetadata(metadata)
      case other =>
        if (metadata == Metadata.empty) {
          Alias(other, name)()
        } else {
          Alias(other, name)(explicitMetadata = Some(metadata))
        }
    }
  }
}

case class DataFrameDropColumns(dropList: Seq[Expression], child: LogicalPlan) extends UnaryNode {
  override def output: Seq[Attribute] = Nil

  override def maxRows: Option[Long] = child.maxRows
  override def maxRowsPerPartition: Option[Long] = child.maxRowsPerPartition

  final override val nodePatterns: Seq[TreePattern] = Seq(DF_DROP_COLUMNS)

  override lazy val resolved: Boolean = false

  override protected def withNewChildInternal(newChild: LogicalPlan): DataFrameDropColumns =
    copy(child = newChild)
}

/**
 * Applies a [[Generator]] to a stream of input rows, combining the
 * output of each into a new stream of rows.  This operation is similar to a `flatMap` in functional
 * programming with one important additional feature, which allows the input rows to be joined with
 * their output.
 *
 * @param generator the generator expression
 * @param unrequiredChildIndex this parameter starts as Nil and gets filled by the Optimizer.
 *                             It's used as an optimization for omitting data generation that will
 *                             be discarded next by a projection.
 *                             A common use case is when we explode(array(..)) and are interested
 *                             only in the exploded data and not in the original array. before this
 *                             optimization the array got duplicated for each of its elements,
 *                             causing O(n^^2) memory consumption. (see [SPARK-21657])
 *                             The analyzer sets it for the Generate of GAP FILL, whose generator
 *                             is `GapFillRows`, so that only the PARTITION BY columns pass
 *                             through: each row that GAP FILL adds is joined with the passed
 *                             columns of the input row it is made from. A rule that recomputes it
 *                             must still pass only the PARTITION BY columns through.
 * @param outer when true, each input row will be output at least once, even if the output of the
 *              given `generator` is empty.
 * @param qualifier Qualifier for the attributes of generator(UDTF)
 * @param generatorOutput The output schema of the Generator.
 * @param child Children logical plan node
 */
case class Generate(
    generator: Generator,
    unrequiredChildIndex: Seq[Int],
    outer: Boolean,
    qualifier: Option[String],
    generatorOutput: Seq[Attribute],
    child: LogicalPlan)
  extends UnaryNode {

  final override val nodePatterns: Seq[TreePattern] = Seq(GENERATE)

  lazy val requiredChildOutput: Seq[Attribute] = {
    val unrequiredSet = unrequiredChildIndex.toSet
    child.output.zipWithIndex.filterNot(t => unrequiredSet.contains(t._2)).map(_._1)
  }

  override lazy val resolved: Boolean = {
    generator.resolved &&
      childrenResolved &&
      generator.elementSchema.length == generatorOutput.length &&
      generatorOutput.forall(_.resolved)
  }

  override def producedAttributes: AttributeSet = AttributeSet(generatorOutput)

  def nullableOutput: Seq[Attribute] = {
    generatorOutput.map { a =>
      a.withNullability(outer || a.nullable)
    }
  }

  def qualifiedGeneratorOutput: Seq[Attribute] = {
    qualifier.map { q =>
      // prepend the new qualifier to the existed one
      nullableOutput.map(a => a.withQualifier(Seq(q)))
    }.getOrElse(nullableOutput)
  }

  def output: Seq[Attribute] = requiredChildOutput ++ qualifiedGeneratorOutput

  override protected def withNewChildInternal(newChild: LogicalPlan): Generate =
    copy(child = newChild)
}

case class Filter(condition: Expression, child: LogicalPlan)
  extends OrderPreservingUnaryNode with PredicateHelper {
  override def output: Seq[Attribute] = child.output

  override def maxRows: Option[Long] = condition match {
    case Literal.FalseLiteral => Some(0L)
    case _ => child.maxRows
  }

  override def maxRowsPerPartition: Option[Long] = condition match {
    case Literal.FalseLiteral => Some(0L)
    case _ => child.maxRowsPerPartition
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(FILTER)

  override protected lazy val validConstraints: ExpressionSet = {
    val predicates = splitConjunctivePredicates(condition)
      .filterNot(SubqueryExpression.hasCorrelatedSubquery)
    child.constraints.union(ExpressionSet(predicates))
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): Filter =
    copy(child = newChild)
}

abstract class SetOperation(left: LogicalPlan, right: LogicalPlan) extends BinaryNode {

  def duplicateResolved: Boolean = left.outputSet.intersect(right.outputSet).isEmpty

  protected def leftConstraints: ExpressionSet = left.constraints

  protected def rightConstraints: ExpressionSet = {
    require(left.output.size == right.output.size)
    val attributeRewrites = AttributeMap(right.output.zip(left.output))
    right.constraints.map(_ transform {
      case a: Attribute => attributeRewrites(a)
    })
  }

  override lazy val resolved: Boolean =
    childrenResolved &&
      left.output.length == right.output.length &&
      left.output.zip(right.output).forall { case (l, r) =>
        DataTypeUtils.sameType(l.dataType, r.dataType)
      } && duplicateResolved
}

object SetOperation {
  def unapply(p: SetOperation): Option[(LogicalPlan, LogicalPlan)] = Some((p.left, p.right))
}

case class Intersect(
    left: LogicalPlan,
    right: LogicalPlan,
    isAll: Boolean) extends SetOperation(left, right) {

  override def nodeName: String = getClass.getSimpleName + ( if ( isAll ) " All" else "" )

  final override val nodePatterns: Seq[TreePattern] = Seq(INTERSECT)

  override def output: Seq[Attribute] = {
    if (conf.getConf(SQLConf.LAZY_SET_OPERATOR_OUTPUT)) {
      lazyOutput
    } else {
      computeOutput()
    }
  }

  override def metadataOutput: Seq[Attribute] = Nil

  override protected lazy val validConstraints: ExpressionSet =
    leftConstraints.union(rightConstraints)

  override def maxRows: Option[Long] = {
    if (children.exists(_.maxRows.isEmpty)) {
      None
    } else {
      Some(children.flatMap(_.maxRows).min)
    }
  }

  override protected def withNewChildrenInternal(
    newLeft: LogicalPlan, newRight: LogicalPlan): Intersect = copy(left = newLeft, right = newRight)

  private lazy val lazyOutput: Seq[Attribute] = computeOutput()

  private def computeOutput(): Seq[Attribute] = Intersect.mergeChildOutputs(children.map(_.output))
}

/** Factory methods for `Intersect` nodes. */
object Intersect {
  /** We don't use right.output because those rows get excluded from the set. */
  def mergeChildOutputs(childOutputs: Seq[Seq[Attribute]]): Seq[Attribute] =
    childOutputs.head.zip(childOutputs.tail.head).map { case (leftAttr, rightAttr) =>
      leftAttr.withNullability(leftAttr.nullable && rightAttr.nullable)
    }
}

case class Except(
    left: LogicalPlan,
    right: LogicalPlan,
    isAll: Boolean) extends SetOperation(left, right) {
  override def nodeName: String = getClass.getSimpleName + ( if ( isAll ) " All" else "" )

  override def output: Seq[Attribute] = {
    if (conf.getConf(SQLConf.LAZY_SET_OPERATOR_OUTPUT)) {
      lazyOutput
    } else {
      computeOutput()
    }
  }

  override def metadataOutput: Seq[Attribute] = Nil

  final override val nodePatterns : Seq[TreePattern] = Seq(EXCEPT)

  override protected lazy val validConstraints: ExpressionSet = leftConstraints

  override def maxRows: Option[Long] = left.maxRows

  override protected def withNewChildrenInternal(
    newLeft: LogicalPlan, newRight: LogicalPlan): Except = copy(left = newLeft, right = newRight)

  private lazy val lazyOutput: Seq[Attribute] = computeOutput()

  private def computeOutput(): Seq[Attribute] = Except.mergeChildOutputs(children.map(_.output))
}

/** Factory methods for `Except` nodes. */
object Except {
  /** We don't use right.output because those rows get excluded from the set. */
  def mergeChildOutputs(childOutputs: Seq[Seq[Attribute]]): Seq[Attribute] = childOutputs.head
}

/** Factory methods for `Union` nodes. */
object Union {
  def apply(left: LogicalPlan, right: LogicalPlan): Union = {
    Union (left :: right :: Nil)
  }

  // updating nullability to make all the children consistent
  def mergeChildOutputs(childOutputs: Seq[Seq[Attribute]]): Seq[Attribute] = {
    val mergeVarchar = mergesVarcharTypes(SQLConf.get)
    // A declared type parses the same way for every column of one call, so parse it only once.
    val parsedTypes = mutable.HashMap.empty[String, Option[DataType]]
    childOutputs.transpose.map { attrs =>
      val firstAttr = attrs.head
      val nullable = attrs.exists(_.nullable)
      val newDt = attrs.map(_.dataType).reduce(StructType.unionLikeMerge)
      val merged = if (firstAttr.dataType == newDt) {
        firstAttr.withNullability(nullable)
      } else {
        AttributeReference(firstAttr.name, newDt, nullable, firstAttr.metadata)(
          firstAttr.exprId, firstAttr.qualifier)
      }
      if (mergeVarchar) mergeVarcharTypes(attrs, merged, parsedTypes) else merged
    }
  }

  /**
   * Whether a union merges the declared VARCHAR types of its children. VARCHAR is a STRING whose
   * declared type is in its metadata only in the default mode. With first-class CHAR/VARCHAR
   * types the declared types are data types, which the merge leaves alone.
   */
  def mergesVarcharTypes(conf: SQLConf): Boolean =
    !conf.getConf(SQLConf.LEGACY_UNION_VARCHAR_FIRST_CHILD_LENGTH) &&
      !conf.charVarcharFirstClassTypes

  /**
   * The metadata to keep on the cast that union type coercion adds to a child's column, or None.
   * A cast that changes only nullability keeps the column's values, so it keeps the declared type
   * and the union keys that the merge reads. Without them a column that needs no other change
   * would lose its declared type only because another column of the union needs a cast, and the
   * optimizer, which later removes such a cast, would give the union a different declared type.
   */
  def coercionCastMetadata(attr: Attribute, targetType: DataType): Option[Metadata] = {
    import CharVarcharUtils._
    val keys = Seq(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, UNION_FIRST_SELECT_TYPE_METADATA_KEY,
      UNION_VARCHAR_NOT_WIDENED_METADATA_KEY)
    if (mergesVarcharTypes(SQLConf.get) &&
        attr.metadata.contains(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY) &&
        DataType.equalsIgnoreNullability(attr.dataType, targetType)) {
      val builder = new MetadataBuilder()
      keys.filter(attr.metadata.contains).foreach { key =>
        if (key == UNION_VARCHAR_NOT_WIDENED_METADATA_KEY) {
          builder.putBoolean(key, attr.metadata.getBoolean(key))
        } else {
          builder.putString(key, attr.metadata.getString(key))
        }
      }
      Some(builder.build())
    } else {
      None
    }
  }

  /**
   * The output of a union takes the metadata of its first child, which holds the declared type
   * of a CHAR or VARCHAR column. When every SELECT of the union declares a VARCHAR type, and the
   * declared types differ only in VARCHAR lengths, this gives the output the widest length at
   * each position. Otherwise, for example when a SELECT returns a STRING, a CHAR or a NULL
   * literal, the output keeps the first SELECT's declared type, as before.
   *
   * SQL and Spark Connect build `a UNION ALL b UNION ALL c` as nested unions, while classic
   * `Dataset.union` and CombineUnions build one union, so the result must not depend on the
   * nesting. A union's output carries two internal keys for an enclosing union: the first
   * SELECT's declared type when the merge widened it, which an enclosing union that cannot widen
   * restores, and a mark when the merge could not widen, which makes an enclosing union keep the
   * first SELECT's declared type too.
   *
   * TODO: Tables and views created from a union store only its declared type, so a
   * union over them widens it even when it came from a union that could not widen. A Data
   * Source V2 write of a widened union always checks the lengths, so such a union cannot store
   * longer values, see V2WriteCommand.areCompatible.
   */
  private def mergeVarcharTypes(
      attrs: Seq[Attribute],
      merged: Attribute,
      parsedTypes: mutable.Map[String, Option[DataType]]): Attribute = {
    import CharVarcharUtils._
    // The union keys are set only together with a declared type, so a column without any
    // declared type, the common case, has nothing to merge.
    if (!attrs.exists(_.metadata.contains(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY))) {
      return merged
    }
    val declared = attrs.map(a => getRawTypeString(a.metadata))
    val distinct = declared.distinct
    val notWidened = attrs.exists(_.metadata.contains(UNION_VARCHAR_NOT_WIDENED_METADATA_KEY))
    if (!notWidened && distinct.size == 1) {
      // The same declared type in every child: the first child's metadata is right.
      return merged
    }
    val first = attrs.head.metadata
    val firstSelect = if (first.contains(UNION_FIRST_SELECT_TYPE_METADATA_KEY)) {
      Some(first.getString(UNION_FIRST_SELECT_TYPE_METADATA_KEY))
    } else {
      declared.head
    }
    def hasVarchar(t: String): Boolean = t.toLowerCase(Locale.ROOT).contains("varchar")
    val widest = if (notWidened || !distinct.forall(_.exists(hasVarchar))) {
      None
    } else {
      widestVarcharType(distinct.flatten, merged.dataType, parsedTypes)
    }
    val builder = new MetadataBuilder().withMetadata(first)
      .remove(UNION_FIRST_SELECT_TYPE_METADATA_KEY)
      .remove(UNION_VARCHAR_NOT_WIDENED_METADATA_KEY)
    (widest, firstSelect) match {
      case (Some(w), Some(t)) if w.catalogString != t =>
        builder.putString(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, w.catalogString)
          .putString(UNION_FIRST_SELECT_TYPE_METADATA_KEY, t)
      case (_, Some(t)) =>
        builder.putString(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, t)
        if (widest.isEmpty && hasVarchar(t)) {
          builder.putBoolean(UNION_VARCHAR_NOT_WIDENED_METADATA_KEY, true)
        }
      case (_, None) =>
        builder.remove(CHAR_VARCHAR_TYPE_STRING_METADATA_KEY)
    }
    val metadata = builder.build()
    if (metadata == merged.metadata) merged else merged.withMetadata(metadata)
  }

  // A top-level VARCHAR without a collation, as catalogString writes it.
  private val PLAIN_VARCHAR = "varchar\\((\\d+)\\)".r

  /**
   * The widest of the given distinct declared types, in the order of the children, or None if
   * they cannot be widened to one type. Plain top-level VARCHAR types, the common case, need no
   * parsing, because the union's output is computed again for each union node that analysis and
   * optimization create, and on every read when spark.sql.lazySetOperatorOutput.enabled is false;
   * other types are parsed once per merge call. The widest type must be the union output's data
   * type once CHAR/VARCHAR are replaced with STRING, which also rejects a type that the parser
   * reads differently in this session, such as a TIMESTAMP field under
   * spark.sql.timestampType=TIMESTAMP_NTZ.
   *
   * TODO: Declared types other than plain VARCHAR are parsed again for each union node that
   * analysis and optimization create, which slows the analysis of long union chains over nested
   * or collated VARCHAR types. Merging declared strings that differ only in their VARCHAR lengths
   * without the parser, or caching parsed types by the string and the settings the type parser
   * reads, such as spark.sql.timestampType, would avoid it.
   */
  private def widestVarcharType(
      declared: Seq[String],
      outputType: DataType,
      parsedTypes: mutable.Map[String, Option[DataType]]): Option[DataType] = {
    val plainLengths = declared.collect { case PLAIN_VARCHAR(n) => n.toInt }
    val widest = if (plainLengths.length == declared.length) {
      Some(VarcharType(plainLengths.max))
    } else {
      val parsed = declared.map { t =>
        parsedTypes.getOrElseUpdate(t, try {
          Some(CharVarcharUtils.parseRawType(t))
        } catch {
          // catalogString leaves struct field names unquoted, so names with special characters
          // (for example `a.b`) cannot be parsed back.
          case _: ParseException => None
        })
      }
      parsed.reduce { (a, b) =>
        for (x <- a; y <- b; wider <- widerVarcharType(x, y)) yield wider
      }
    }
    widest.filter { wider =>
      DataType.equalsIgnoreNullability(
        CharVarcharUtils.replaceCharVarcharWithString(wider), outputType)
    }
  }

  /**
   * The type with the widest VARCHAR length of two declared types, or None. At each VARCHAR
   * position it takes the larger length when both types have the same effective collation there.
   * It pairs struct fields by position and keeps the first type's field names, combines the
   * nullability of array elements, map values and struct fields, and returns None when any other
   * part differs.
   */
  private def widerVarcharType(a: DataType, b: DataType): Option[DataType] = (a, b) match {
    case (x: VarcharType, y: VarcharType) if x.collationId == y.collationId =>
      Some(if (x.length >= y.length) x else x.copy(length = y.length))
    case (ArrayType(e1, n1), ArrayType(e2, n2)) =>
      widerVarcharType(e1, e2).map(ArrayType(_, n1 || n2))
    case (MapType(k1, v1, n1), MapType(k2, v2, n2)) =>
      for (k <- widerVarcharType(k1, k2); v <- widerVarcharType(v1, v2))
        yield MapType(k, v, n1 || n2)
    case (StructType(f1), StructType(f2)) if f1.length == f2.length =>
      val fields = f1.zip(f2).map { case (x, y) =>
        widerVarcharType(x.dataType, y.dataType).map(dt =>
          x.copy(dataType = dt, nullable = x.nullable || y.nullable))
      }
      if (fields.forall(_.isDefined)) Some(StructType(fields.flatten)) else None
    case _ if a == b => Some(a)
    case _ => None
  }
}

/**
 * Helper base class for Union and UnionLoop logical nodes that contains their commonalities.
 * It reflects similarities of UNION ALL's two different use cases 1) for combining two or
 * more result sets, and 2) for combining anchor and recursive parts in the recursive CTE.
 *
 * Most of these methods historically existed in the Union node before the implementation of
 * the recursive CTE. One notable difference between two is that Union may have more than two
 * children while UnionLoop strictly has two (anchor and recursion).
 */
abstract class UnionBase extends LogicalPlan {
  override def output: Seq[Attribute] = {
    if (conf.getConf(SQLConf.LAZY_SET_OPERATOR_OUTPUT)) {
      lazyOutput
    } else {
      computeOutput()
    }
  }

  override def metadataOutput: Seq[Attribute] = Nil

  private lazy val lazyOutput: Seq[Attribute] = computeOutput()

  protected def computeOutput(): Seq[Attribute] = Union.mergeChildOutputs(children.map(_.output))

  /**
   * Maps the constraints containing a given (original) sequence of attributes to those with a
   * given (reference) sequence of attributes. Given the nature of union, we expect that the
   * mapping between the original and reference sequences are symmetric.
   */
  private def rewriteConstraints(reference: Seq[Attribute],
      original: Seq[Attribute],
      constraints: ExpressionSet): ExpressionSet = {
    require(reference.size == original.size)
    val attributeRewrites = AttributeMap(original.zip(reference))
    constraints.map(_ transform {
      case a: Attribute => attributeRewrites(a)
    })
  }

  private def merge(a: ExpressionSet, b: ExpressionSet): ExpressionSet = {
    val common = a.intersect(b)
    // The constraint with only one reference could be easily inferred as predicate.
    // Grouping the constraints by it's references so we can combine the constraints with same
    // reference together.
    val othera = a.diff(common).filter(_.references.size == 1).groupBy(_.references.head)
    val otherb = b.diff(common).filter(_.references.size == 1).groupBy(_.references.head)
    // loose the constraints by: A1 && B1 || A2 && B2  ->  (A1 || A2) && (B1 || B2)
    val others = (othera.keySet intersect otherb.keySet).map { attr =>
      Or(othera(attr).reduceLeft(And), otherb(attr).reduceLeft(And))
    }
    common ++ others
  }

  override protected lazy val validConstraints: ExpressionSet = {
    children
      .map(child => rewriteConstraints(children.head.output, child.output, child.constraints))
      .reduce(merge(_, _))
  }




  /**
   * Checks whether the child outputs are compatible by using `DataType.equalsStructurally`. Do
   * that by comparing the size of the output with the size of the first child's output and by
   * comparing output data types with the data types of the first child's output.
   *
   * This method needs to be evaluated after `childrenResolved`.
   */
  def allChildrenCompatible: Boolean = childrenResolved && children.tail.forall { child =>
    child.output.length == children.head.output.length &&
      child.output.zip(children.head.output).forall {
        case (l, r) => DataType.equalsStructurally(l.dataType, r.dataType, true)
      }
  }
}

/**
 * Extractor and helper methods for Union and SequentialStreamingUnion.
 * Does not match other UnionBase subtypes like UnionLoop.
 */
object SequentialOrSimpleUnion {
  /**
   * Extractor that matches Union and SequentialStreamingUnion for optimizer rules.
   */
  def unapply(plan: LogicalPlan): Option[UnionBase] = plan match {
    case u: Union => Some(u)
    case u: SequentialStreamingUnion => Some(u)
    case _ => None
  }

  /**
   * Returns true if both unions are the same concrete type.
   * Used during flattening to ensure Union and SequentialStreamingUnion are not merged.
   */
  def isSameType(u1: UnionBase, u2: UnionBase): Boolean = (u1, u2) match {
    case (_: Union, _: Union) => true
    case (_: SequentialStreamingUnion, _: SequentialStreamingUnion) => true
    case _ => false
  }

  /**
   * Extracts byName flag from Union or SequentialStreamingUnion.
   */
  def byName(u: UnionBase): Boolean = u match {
    case union: Union => union.byName
    case ssu: SequentialStreamingUnion => ssu.byName
  }

  /**
   * Extracts allowMissingCol flag from Union or SequentialStreamingUnion.
   */
  def allowMissingCol(u: UnionBase): Boolean = u match {
    case union: Union => union.allowMissingCol
    case ssu: SequentialStreamingUnion => ssu.allowMissingCol
  }

  /**
   * Creates a new union of the same type with the specified children.
   * This is needed when the number of children may change (e.g., flattening) and we need
   * to preserve the UnionBase return type rather than getting back LogicalPlan.
   */
  def withNewChildren(u: UnionBase, newChildren: Seq[LogicalPlan]): UnionBase = u match {
    case union: Union => union.copy(children = newChildren)
    case ssu: SequentialStreamingUnion => ssu.copy(children = newChildren)
  }
}

/**
 * Logical plan for unioning multiple plans, without a distinct. This is UNION ALL in SQL.
 *
 * NOTE: Child ordering is NOT semantically significant. Children are processed in parallel
 * and their order does not affect the result. This allows Union-specific optimizations to
 * reorder children (e.g., for performance), unlike SequentialStreamingUnion where order matters.
 *
 * @param byName          Whether resolves columns in the children by column names.
 * @param allowMissingCol Allows missing columns in children query plans. If it is true,
 *                        this function allows different set of column names between two Datasets.
 *                        This can be set to true only if `byName` is true.
 */
case class Union(
    children: Seq[LogicalPlan],
    byName: Boolean = false,
    allowMissingCol: Boolean = false) extends UnionBase {
  assert(!allowMissingCol || byName, "`allowMissingCol` can be true only if `byName` is true.")

  override lazy val maxRows: Option[Long] = {
    val sum = children.foldLeft(Option(BigInt(0))) {
      case (Some(acc), child) =>
        child.maxRows match {
          case Some(n) =>
            val newSum = acc + n
            if (newSum.isValidLong) Some(newSum) else None
          case None => None
        }
      case (None, _) => None
    }
    sum.map(_.toLong)
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(UNION)

  /**
   * Note the definition has assumption about how union is implemented physically.
   */
  override lazy val maxRowsPerPartition: Option[Long] = {
    val sum = children.foldLeft(Option(BigInt(0))) {
      case (Some(acc), child) =>
        child.maxRowsPerPartition match {
          case Some(n) =>
            val newSum = acc + n
            if (newSum.isValidLong) Some(newSum) else None
          case None => None
        }
      case (None, _) => None
    }
    sum.map(_.toLong)
  }

  private def duplicatesResolvedPerBranch: Boolean =
    children.forall(child => child.outputSet.size == child.output.size)

  def duplicatesResolvedBetweenBranches: Boolean = {
    children.map(_.outputSet.size).sum ==
      AttributeSet.fromAttributeSets(children.map(_.outputSet)).size
  }

  override lazy val resolved: Boolean = {
    children.length > 1 &&
    !(byName || allowMissingCol) &&
    childrenResolved &&
    allChildrenCompatible &&
    (!conf.unionIsResolvedWhenDuplicatesPerChildResolved || duplicatesResolvedPerBranch)
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[LogicalPlan]): Union =
    copy(children = newChildren)
}

object Join {
  def computeOutput(
    joinType: JoinType,
    leftOutput: Seq[Attribute],
    rightOutput: Seq[Attribute]
  ): Seq[Attribute] = {
    joinType match {
      case j: ExistenceJoin =>
        leftOutput :+ j.exists
      case LeftExistence(_) =>
        leftOutput
      case LeftOuter | LeftSingle =>
        leftOutput ++ rightOutput.map(_.withNullability(true))
      case RightOuter =>
        leftOutput.map(_.withNullability(true)) ++ rightOutput
      case FullOuter =>
        leftOutput.map(_.withNullability(true)) ++ rightOutput.map(_.withNullability(true))
      case _ =>
        leftOutput ++ rightOutput
    }
  }
}

case class Join(
    left: LogicalPlan,
    right: LogicalPlan,
    joinType: JoinType,
    condition: Option[Expression],
    hint: JoinHint)
  extends BinaryNode with PredicateHelper {

  override lazy val maxRows: Option[Long] = {
    joinType match {
      case Inner | Cross | FullOuter | LeftOuter | RightOuter
          if left.maxRows.isDefined && right.maxRows.isDefined =>
        val leftMaxRows = BigInt(left.maxRows.get)
        val rightMaxRows = BigInt(right.maxRows.get)
        val minRows = joinType match {
          case LeftOuter => leftMaxRows
          case RightOuter => rightMaxRows
          case FullOuter => leftMaxRows + rightMaxRows
          case _ => BigInt(0)
        }
        val maxRows = (leftMaxRows * rightMaxRows).max(minRows)
        if (maxRows.isValidLong) {
          Some(maxRows.toLong)
        } else {
          None
        }

      case LeftSemi | LeftAnti | LeftSingle =>
        left.maxRows

      case _ =>
        None
    }
  }

  override def output: Seq[Attribute] = {
    val base = Join.computeOutput(joinType, left.output, right.output)
    if (isStateful) WidenStatefulOpNullability.widenOutputForStatefulOp(base) else base
  }

  override def metadataOutput: Seq[Attribute] = {
    joinType match {
      case ExistenceJoin(_) =>
        left.metadataOutput
      case LeftExistence(_) =>
        left.metadataOutput
      case _ =>
        children.flatMap(_.metadataOutput)
    }
  }

  override protected lazy val validConstraints: ExpressionSet = {
    joinType match {
      case _: InnerLike if condition.isDefined =>
        left.constraints
          .union(right.constraints)
          .union(ExpressionSet(splitConjunctivePredicates(condition.get)))
      case LeftSemi if condition.isDefined =>
        left.constraints
          .union(ExpressionSet(splitConjunctivePredicates(condition.get)))
      case j: ExistenceJoin =>
        left.constraints
      case _: InnerLike =>
        left.constraints.union(right.constraints)
      case LeftExistence(_) =>
        left.constraints
      case LeftOuter | LeftSingle =>
        left.constraints
      case RightOuter =>
        right.constraints
      case _ =>
        ExpressionSet()
    }
  }

  def duplicateResolved: Boolean = left.outputSet.intersect(right.outputSet).isEmpty

  // Joins are only resolved if they don't introduce ambiguous expression ids.
  // NaturalJoin should be ready for resolution only if everything else is resolved here
  lazy val resolvedExceptNatural: Boolean = {
    childrenResolved &&
      expressions.forall(_.resolved) &&
      duplicateResolved &&
      condition.forall(_.dataType == BooleanType)
  }

  // if not a natural join, use `resolvedExceptNatural`. if it is a natural join or
  // using join, we still need to eliminate natural or using before we mark it resolved.
  override lazy val resolved: Boolean = joinType match {
    case NaturalJoin(_) => false
    case UsingJoin(_, _) => false
    case _ => resolvedExceptNatural
  }

  override val nodePatterns : Seq[TreePattern] = {
    var patterns = Seq(JOIN)
    joinType match {
      case _: InnerLike => patterns = patterns :+ INNER_LIKE_JOIN
      case LeftOuter | FullOuter | RightOuter | LeftSingle => patterns = patterns :+ OUTER_JOIN
      case LeftSemiOrAnti(_) => patterns = patterns :+ LEFT_SEMI_OR_ANTI_JOIN
      case NaturalJoin(_) | UsingJoin(_, _) => patterns = patterns :+ NATURAL_LIKE_JOIN
      case _ =>
    }
    patterns
  }

  // Ignore hint for canonicalization, and normalize the join type, see `JoinType.canonicalized`.
  protected override def doCanonicalize(): LogicalPlan =
    super.doCanonicalize().asInstanceOf[Join].copy(
      joinType = joinType.canonicalized, hint = JoinHint.NONE)

  // Do not include an empty join hint in string description
  protected override def stringArgs: Iterator[Any] = super.stringArgs.filter { e =>
    (!e.isInstanceOf[JoinHint]
      || e.asInstanceOf[JoinHint].leftHint.isDefined
      || e.asInstanceOf[JoinHint].rightHint.isDefined)
  }

  override protected def withNewChildrenInternal(
    newLeft: LogicalPlan, newRight: LogicalPlan): Join = copy(left = newLeft, right = newRight)

  override def isStateful: Boolean = left.isStreaming && right.isStreaming
}

/**
 * A logical plan that combines the columns of two DataFrames that derive from the same
 * base plan through chains of Project nodes. This node is always unresolved and must be
 * rewritten by [[ResolveZip]] into a chain of Project nodes over the shared base plan
 * during analysis. If the two children do not share the same base plan (after stripping
 * outer Projects), or if either side contains a non-scalar Python UDF, analysis will fail
 * with ZIP_PLANS_NOT_MERGEABLE.
 */
case class Zip(left: LogicalPlan, right: LogicalPlan) extends BinaryNode {
  override def output: Seq[Attribute] = left.output ++ right.output

  override def maxRows: Option[Long] = left.maxRows

  override def maxRowsPerPartition: Option[Long] = left.maxRowsPerPartition

  final override val nodePatterns: Seq[TreePattern] = Seq(ZIP)

  // Always unresolved -- must be rewritten by ResolveZip during analysis.
  override lazy val resolved: Boolean = false

  override protected def withNewChildrenInternal(
      newLeft: LogicalPlan, newRight: LogicalPlan): Zip = copy(left = newLeft, right = newRight)
}

/**
 * Insert query result into a directory.
 *
 * @param isLocal Indicates whether the specified directory is local directory
 * @param storage Info about output file, row and what serialization format
 * @param provider Specifies what data source to use; only used for data source file.
 * @param child The query to be executed
 * @param overwrite If true, the existing directory will be overwritten
 *
 * Note that this plan is unresolved and has to be replaced by the concrete implementations
 * during analysis.
 */
case class InsertIntoDir(
    isLocal: Boolean,
    storage: CatalogStorageFormat,
    provider: Option[String],
    child: LogicalPlan,
    overwrite: Boolean = true)
  extends UnaryNode with CTEInChildren {

  override def output: Seq[Attribute] = Seq.empty
  override def metadataOutput: Seq[Attribute] = Nil
  override lazy val resolved: Boolean = false

  override protected def withNewChildInternal(newChild: LogicalPlan): InsertIntoDir =
    copy(child = newChild)
}

/**
 * A container for holding the view description(CatalogTable) and info whether the view is temporary
 * or not. If it's a SQL (temp) view, the child should be a logical plan parsed from the
 * `CatalogTable.viewText`. Otherwise, the view is a temporary one created from a dataframe and the
 * view description should contain a `VIEW_CREATED_FROM_DATAFRAME` property; in this case, the child
 * must be already resolved.
 *
 * This operator will be removed at the end of analysis stage.
 *
 * @param desc A view description(CatalogTable) that provides necessary information to resolve the
 *             view.
 * @param isTempView A flag to indicate whether the view is temporary or not.
 * @param child The logical plan of a view operator. If the view description is available, it should
 *              be a logical plan parsed from the `CatalogTable.viewText`.
 * @param options The configuration used when reading data.
 */
case class View(
    desc: CatalogTable,
    isTempView: Boolean,
    child: LogicalPlan,
    options: CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty) extends UnaryNode {
  override def output: Seq[Attribute] = child.output

  override def metadataOutput: Seq[Attribute] = Nil

  override def simpleString(maxFields: Int): String = {
    s"View (${desc.identifier}, ${truncatedString(output, "[", ", ", "]", maxFields)})"
  }

  override def doCanonicalize(): LogicalPlan = child match {
    case p: Project if p.resolved && canRemoveProject(p) => p.child.canonicalized
    case _ => child.canonicalized
  }

  def isTempViewStoringAnalyzedPlan: Boolean =
    isTempView && desc.properties.contains(VIEW_STORING_ANALYZED_PLAN)

  // When resolving a SQL view, we use an extra Project to add cast and alias to make sure the view
  // output schema doesn't change even if the table referenced by the view is changed after view
  // creation. We should remove this extra Project during canonicalize if it does nothing.
  // See more details in `SessionCatalog.fromCatalogTable`.
  private def canRemoveProject(p: Project): Boolean = {
    p.output.length == p.child.output.length && p.projectList.zip(p.child.output).forall {
      case (Alias(cast: Cast, name), childAttr) =>
        cast.child match {
          case a: AttributeReference =>
            a.dataType == cast.dataType && a.name == name && childAttr.semanticEquals(a)
          case _ => false
        }
      case _ => false
    }
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): View =
    copy(child = newChild)
}

object View {
  def effectiveSQLConf(
      configs: Map[String, String],
      isTempView: Boolean,
      createSparkVersion: String = ""): SQLConf = {
    val activeConf = SQLConf.get
    // For temporary view, we always use captured sql configs
    if (activeConf.useCurrentSQLConfigsForView && !isTempView) return activeConf

    val sqlConf = new SQLConf()
    for ((k, v) <- configs) {
      sqlConf.settings.put(k, v)
    }
    Analyzer.retainResolutionConfigsForAnalysis(
      newConf = sqlConf,
      existingConf = activeConf,
      createSparkVersion = createSparkVersion
    )

    sqlConf
  }
}

case class WithWindowDefinition(
    windowDefinitions: Map[String, WindowSpecDefinition],
    child: LogicalPlan) extends UnaryNode {
  override def output: Seq[Attribute] = child.output
  final override val nodePatterns: Seq[TreePattern] = Seq(WITH_WINDOW_DEFINITION)
  override protected def withNewChildInternal(newChild: LogicalPlan): WithWindowDefinition =
    copy(child = newChild)
}

/**
 * @param order  The ordering expressions
 * @param global True means global sorting apply for entire data set,
 *               False means sorting only apply within the partition.
 * @param child  Child logical plan
 */
case class Sort(
    order: Seq[SortOrder],
    global: Boolean,
    child: LogicalPlan,
    hint: Option[SortHint] = None) extends UnaryNode {
  override def output: Seq[Attribute] = child.output
  override def maxRows: Option[Long] = child.maxRows
  override def maxRowsPerPartition: Option[Long] = {
    if (global) maxRows else child.maxRowsPerPartition
  }
  override def outputOrdering: Seq[SortOrder] = order
  final override val nodePatterns: Seq[TreePattern] = Seq(SORT)
  override protected def withNewChildInternal(newChild: LogicalPlan): Sort = copy(child = newChild)
}

/** Factory for constructing new `Range` nodes. */
object Range {
  def apply(start: Long, end: Long, step: Long, numSlices: Int): Range = {
    Range(start, end, step, Some(numSlices))
  }

  def getOutputAttrs: Seq[Attribute] = {
    toAttributes(StructType(Array(StructField("id", LongType, nullable = false))))
  }

  private def typeCoercion: TypeCoercionBase = {
    if (SQLConf.get.ansiEnabled) AnsiTypeCoercion else TypeCoercion
  }

  private def castAndEval[T](
      expression: Expression, dataType: DataType, paramIndex: Int, paramName: String): T = {
    if (!expression.foldable) {
      throw QueryCompilationErrors.nonFoldableArgumentError(
        "range", paramName, dataType)
    }
    typeCoercion.implicitCast(expression, dataType)
      .map(_.eval())
      .filter(_ != null)
      .getOrElse {
        throw QueryCompilationErrors
          .unexpectedInputDataTypeError("range", paramIndex, dataType, expression)
      }.asInstanceOf[T]
  }

  def toLong(expression: Expression, paramIndex: Int, paramName: String): Long =
    castAndEval[Long](expression, LongType, paramIndex, paramName)

  def toInt(expression: Expression, paramIndex: Int, paramName: String): Int =
    castAndEval[Int](expression, IntegerType, paramIndex, paramName)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(start[, end[, step[, numSlices]]]) / _FUNC_(end) - Returns a table of values within a specified range.
  """,
  arguments = """
    Arguments:
      * start - An optional BIGINT literal defaulted to 0, marking the first value generated.
      * end - A BIGINT literal marking endpoint (exclusive) of the number generation.
      * step - An optional BIGINT literal defaulted to 1, specifying the increment used when generating values.
      * numParts - An optional INTEGER literal specifying how the production of rows is spread across partitions.
  """,
  examples = """
    Examples:
      > SELECT * FROM _FUNC_(1);
        +---+
        | id|
        +---+
        |  0|
        +---+
      > SELECT * FROM _FUNC_(0, 2);
        +---+
        |id |
        +---+
        |0  |
        |1  |
        +---+
      > SELECT * FROM _FUNC_(0, 4, 2);
        +---+
        |id |
        +---+
        |0  |
        |2  |
        +---+
  """,
  since = "2.0.0",
  group = "table_funcs")
// scalastyle:on line.size.limit
case class Range(
    start: Long,
    end: Long,
    step: Long,
    numSlices: Option[Int],
    override val output: Seq[Attribute] = Range.getOutputAttrs,
    override val isStreaming: Boolean = false)
  extends LeafNode with MultiInstanceRelation {

  require(step != 0, s"step ($step) cannot be 0")

  def this(start: Expression, end: Expression, step: Expression, numSlices: Expression) = {
    this(
      Range.toLong(start, 1, "start"),
      Range.toLong(end, 2, "end"),
      Range.toLong(step, 3, "step"),
      Some(Range.toInt(numSlices, 4, "numSlices")))
  }

  def this(start: Expression, end: Expression, step: Expression) =
    this(
      Range.toLong(start, 1, "start"),
      Range.toLong(end, 2, "end"),
      Range.toLong(step, 3, "step"),
      None)

  def this(start: Expression, end: Expression) = this(start, end, Literal.create(1L, LongType))

  def this(end: Expression) = this(Literal.create(0L, LongType), end)

  val numElements: BigInt = {
    val safeStart = BigInt(start)
    val safeEnd = BigInt(end)
    if ((safeEnd - safeStart) % step == 0 || (safeEnd > safeStart) != (step > 0)) {
      (safeEnd - safeStart) / step
    } else {
      // the remainder has the same sign with range, could add 1 more
      (safeEnd - safeStart) / step + 1
    }
  }

  def toSQL(): String = {
    if (numSlices.isDefined) {
      s"SELECT id AS `${output.head.name}` FROM range($start, $end, $step, ${numSlices.get})"
    } else {
      s"SELECT id AS `${output.head.name}` FROM range($start, $end, $step)"
    }
  }

  override def newInstance(): Range = copy(output = output.map(_.newInstance()))

  override def simpleString(maxFields: Int): String = {
    val splits = if (numSlices.isDefined) { s", splits=$numSlices" } else { "" }
    s"Range ($start, $end, step=$step$splits)"
  }

  override def maxRows: Option[Long] = {
    if (numElements.isValidLong) {
      Some(numElements.toLong)
    } else {
      None
    }
  }

  override def maxRowsPerPartition: Option[Long] = {
    if (numSlices.isDefined) {
      var m = numElements / numSlices.get
      if (numElements % numSlices.get != 0) m += 1
      if (m.isValidLong) Some(m.toLong) else maxRows
    } else {
      maxRows
    }
  }

  override def computeStats(): Statistics = {
    if (numElements == 0) {
      Statistics(sizeInBytes = 0, rowCount = Some(0))
    } else {
      val (minVal, maxVal) = if (!numElements.isValidLong) {
        (None, None)
      } else if (step > 0) {
        (Some(start), Some(start + (numElements.toLong - 1) * step))
      } else {
        (Some(start + (numElements.toLong - 1) * step), Some(start))
      }

      val histogram = if (conf.histogramEnabled) {
        Some(computeHistogramStatistics())
      } else {
        None
      }

      val colStat = ColumnStat(
        distinctCount = Some(numElements),
        max = maxVal,
        min = minVal,
        nullCount = Some(0),
        avgLen = Some(LongType.defaultSize),
        maxLen = Some(LongType.defaultSize),
        histogram = histogram)

      Statistics(
        sizeInBytes = LongType.defaultSize * numElements,
        rowCount = Some(numElements),
        attributeStats = AttributeMap(Seq(output.head -> colStat)))
    }
  }

  private def computeHistogramStatistics(): Histogram = {
    val numBins = conf.histogramNumBins
    val height = numElements.toDouble / numBins
    val percentileArray = (0 to numBins).map(i => i * height).toArray

    val lowerIndexInitial: Double = percentileArray.head
    val lowerBinValueInitial: Long = getRangeValue(0)
    val (_, _, binArray) = percentileArray.tail
      .foldLeft((lowerIndexInitial, lowerBinValueInitial, Seq.empty[HistogramBin])) {
        case ((lowerIndex, lowerBinValue, binAr), upperIndex) =>
          // Integer index for upper and lower values in the bin.
          val upperIndexPos = math.ceil(upperIndex).toInt - 1
          val lowerIndexPos = math.ceil(lowerIndex).toInt - 1

          val upperBinValue = getRangeValue(math.max(upperIndexPos, 0))
          val ndv = math.max(upperIndexPos - lowerIndexPos, 1)
          // Update the lowerIndex and lowerBinValue with upper ones for the next iteration.
          (upperIndex, upperBinValue,
            binAr :+ HistogramBin(lowerBinValue.toDouble, upperBinValue.toDouble, ndv))
      }
    Histogram(height, binArray.toArray)
  }

  // Utility method to compute histogram
  private def getRangeValue(index: Int): Long = {
    assert(index >= 0, "index must be greater than and equal to 0")
    if (step < 0) {
      // Reverse the range values for computing histogram, if the step size is negative.
      start + (numElements.toLong - index - 1) * step
    } else {
      start + index * step
    }
  }

  override def outputOrdering: Seq[SortOrder] = {
    val order = if (step > 0) {
      Ascending
    } else {
      Descending
    }
    output.map(a => SortOrder(a, order))
  }

  // Each slice holds the next consecutive values, so the rows are range partitioned by their
  // ordering, and no two rows are equal by it. A single slice is one partition.
  override private[sql] def partitionLayout: Option[Offset.PartitionLayout] =
    if (numSlices.contains(1)) {
      Some(Offset.OnePartition)
    } else {
      Some(Offset.RangeKeys(outputOrdering, exact = true))
    }
}

/**
 * This is a Group by operator with the aggregate functions and projections.
 *
 * @param groupingExpressions expressions for grouping keys
 * @param aggregateExpressions expressions for a project list, which could contain
 *                             [[AggregateExpression]]s.
 *
 * Note: Currently, aggregateExpressions is the project list of this Group by operator. Before
 * separating projection from grouping and aggregate, we should avoid expression-level optimization
 * on aggregateExpressions, which could reference an expression in groupingExpressions.
 * For example, see the rule [[org.apache.spark.sql.catalyst.optimizer.SimplifyExtractValueOps]]
 */
case class Aggregate(
    groupingExpressions: Seq[Expression],
    aggregateExpressions: Seq[NamedExpression],
    child: LogicalPlan,
    hint: Option[AggregateHint] = None)
  extends UnaryNode {

  override lazy val resolved: Boolean = {
    val hasWindowExpressions = aggregateExpressions.exists ( _.collect {
        case window: WindowExpression => window
      }.nonEmpty
    )

    expressions.forall(_.resolved) && childrenResolved && !hasWindowExpressions
  }

  override def output: Seq[Attribute] = {
    val base = aggregateExpressions.map(_.toAttribute)
    if (isStateful) WidenStatefulOpNullability.widenOutputForStatefulOp(base) else base
  }
  override def metadataOutput: Seq[Attribute] = Nil
  override def maxRows: Option[Long] = {
    if (groupingExpressions.isEmpty) {
      Some(1L)
    } else {
      child.maxRows
    }
  }

  final override val nodePatterns : Seq[TreePattern] = Seq(AGGREGATE)

  override lazy val validConstraints: ExpressionSet = {
    val nonAgg = aggregateExpressions.filter(!_.exists(_.isInstanceOf[AggregateExpression]))
    getAllValidConstraints(nonAgg)
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): Aggregate =
    copy(child = newChild)

  override def isStateful: Boolean = child.isStreaming

  // Whether this Aggregate operator is group only. For example: SELECT a, a FROM t GROUP BY a
  private[sql] def groupOnly: Boolean = {
    // aggregateExpressions can be empty through Dateset.agg,
    // so we should also check groupingExpressions is non empty
    groupingExpressions.nonEmpty && aggregateExpressions.map {
      case Alias(child, _) => child
      case e => e
    }.forall(a => a.foldable || groupingExpressions.exists(g => a.semanticEquals(g)))
  }
}

object Aggregate {
  def isAggregateBufferMutable(schema: StructType): Boolean = {
    schema.forall(f => UnsafeRow.isMutable(f.dataType))
  }

  /**
   * Returns whether grouping keys of this type can use raw binary equality or schema-aware key
   * operations in hash aggregation.
   */
  def supportsHashAggregateGroupingKey(dataType: DataType): Boolean = {
    UnsafeRowKeyOperations.supportsDataType(dataType)
  }

  def supportsHashAggregate(
      aggregateBufferAttributes: Seq[Attribute], groupingExpression: Seq[Expression]): Boolean = {
    val aggregationBufferSchema = DataTypeUtils.fromAttributes(aggregateBufferAttributes)
    isAggregateBufferMutable(aggregationBufferSchema) &&
      groupingExpression.forall(e => supportsHashAggregateGroupingKey(e.dataType))
  }

  def supportsObjectHashAggregate(
      aggregateExpressions: Seq[AggregateExpression],
      groupingExpressions: Seq[Expression]): Boolean = {
    if (groupingExpressions.exists(e => !supportsHashAggregateGroupingKey(e.dataType))) {
      return false
    }

    aggregateExpressions.map(_.aggregateFunction).exists {
      case _: TypedImperativeAggregate[_] => true
      case _ => false
    }
  }
}

case class Window(
    windowExpressions: Seq[NamedExpression],
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    child: LogicalPlan,
    hint: Option[WindowHint] = None) extends UnaryNode {
  override def maxRows: Option[Long] = child.maxRows
  override def output: Seq[Attribute] =
    child.output ++ windowExpressions.map(_.toAttribute)

  override def producedAttributes: AttributeSet = windowOutputSet

  final override val nodePatterns: Seq[TreePattern] = Seq(WINDOW)

  def windowOutputSet: AttributeSet = AttributeSet(windowExpressions.map(_.toAttribute))

  override protected def withNewChildInternal(newChild: LogicalPlan): Window =
    copy(child = newChild)
}

case class WindowGroupLimit(
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    rankLikeFunction: Expression,
    limit: Int,
    child: LogicalPlan) extends UnaryNode {
  assert(orderSpec.nonEmpty && limit > 0)

  override def output: Seq[Attribute] = child.output
  override def maxRows: Option[Long] = child.maxRows
  override def maxRowsPerPartition: Option[Long] = child.maxRowsPerPartition
  final override val nodePatterns: Seq[TreePattern] = Seq(WINDOW_GROUP_LIMIT)
  override protected def withNewChildInternal(newChild: LogicalPlan): WindowGroupLimit =
    copy(child = newChild)
}

object Expand {
  /**
   * Build bit mask from attributes of selected grouping set. A bit in the bitmask is corresponding
   * to an attribute in group by attributes sequence, the selected attribute has corresponding bit
   * set to 0 and otherwise set to 1. For example, if we have GroupBy attributes (a, b, c, d), the
   * bitmask 5(whose binary form is 0101) represents grouping set (a, c).
   *
   * @param groupingSetAttrs The attributes of selected grouping set
   * @param attrMap Mapping group by attributes to its index in attributes sequence
   * @return The bitmask which represents the selected attributes out of group by attributes.
   */
  private def buildBitmask(
    groupingSetAttrs: Seq[Attribute],
    attrMap: Map[Attribute, Int]): Long = {
    val numAttributes = attrMap.size
    assert(numAttributes <= GroupingID.dataType.defaultSize * 8)
    val mask = if (numAttributes != 64) (1L << numAttributes) - 1 else 0xFFFFFFFFFFFFFFFFL
    // Calculate the attribute masks of selected grouping set. For example, if we have GroupBy
    // attributes (a, b, c, d), grouping set (a, c) will produce the following sequence:
    // (15, 7, 13), whose binary form is (1111, 0111, 1101)
    val masks = (mask +: groupingSetAttrs.map(attrMap).map(index =>
      // 0 means that the column at the given index is a grouping column, 1 means it is not,
      // so we unset the bit in bitmap.
      ~(1L << (numAttributes - 1 - index))
    ))
    // Reduce masks to generate an bitmask for the selected grouping set.
    masks.reduce(_ & _)
  }

  /**
   * Apply the all of the GroupExpressions to every input row, hence we will get
   * multiple output rows for an input row.
   *
   * This method performs the following steps:
   *  1. Creates an array of Projections for the child projection, and replaces the projections'
   *     expressions which equal GroupBy expressions with `Literal(null)`, if those expressions are
   *     not set for this grouping set.
   *  2. For each grouping set attribute:
   *      - If the input attribute is in the invalid grouping expression set for this group,
   *        replaces it with constant null.
   *      - Otherwise, fixes the nullable field by using the nullability from
   *        `childOutput ++ groupByAliases`. This is logic from the `UpdateAttributeNullability`
   *        rule in which we align nullability of attributes with the output of the child plan.
   *  3. The `groupingId` is added as the last output, using the bit mask as the concrete value for
   *     it.
   *  4. If `groupingSetsAttrs` has duplicate entries (e.g., `GROUPING SETS ((key), (key))`), adds
   *     one more virtual grouping attribute (`_gen_grouping_pos`) to avoid wrongly grouping rows
   *     with the same grouping ID.
   * 5.  The `groupByAttrs` has different meaning in `Expand.output` (it could be the original
   *     grouping expression or null), so new instances are created for the output.
   *
   * @param groupingSetsAttrs The attributes of grouping sets
   * @param groupByAliases The aliased original group by expressions
   * @param groupByAttrs The attributes of aliased group by expressions
   * @param gid Attribute of the grouping id
   * @param child Child operator
   * @param childOutputOpt Optional child output. If not provided, then `child.output` is used
   */
  def apply(
    groupingSetsAttrs: Seq[Seq[Attribute]],
    groupByAliases: Seq[Alias],
    groupByAttrs: Seq[Attribute],
    gid: Attribute,
    child: LogicalPlan,
    childOutputOpt: Option[Seq[Attribute]] = None): Expand = {
    val childOutput = childOutputOpt.getOrElse(child.output)

    val attrMap = Utils.toMapWithIndex(groupByAttrs)

    val hasDuplicateGroupingSets = groupingSetsAttrs.size !=
      groupingSetsAttrs.map(_.map(_.exprId).toSet).distinct.size

    val nullabilities = (childOutput ++ groupByAliases.map(_.toAttribute)).groupBy(_.exprId).map {
      case (exprId, attributes) => exprId -> attributes.exists(_.nullable)
    }

    val projections = groupingSetsAttrs.zipWithIndex.map { case (groupingSetAttrs, i) =>
      val projAttrs = childOutput ++ groupByAttrs.map { attr =>
        if (!groupingSetAttrs.contains(attr)) {
          Literal.create(null, attr.dataType)
        } else {
          if (nullabilities.contains(attr.exprId)) {
            attr.withNullability(nullabilities(attr.exprId))
          } else {
            attr
          }
        }
      } :+ {
        val bitMask = buildBitmask(groupingSetAttrs, attrMap)
        val dataType = GroupingID.dataType
        Literal.create(
          if (DataTypeUtils.sameType(dataType, IntegerType)) bitMask.toInt
          else bitMask, dataType)
      }

      if (hasDuplicateGroupingSets) {
        projAttrs :+ Literal.create(i, IntegerType)
      } else {
        projAttrs
      }
    }

    val taggedChildOutput =
      if (SQLConf.get.getConf(SQLConf.EXPAND_TAG_PASSTHROUGH_DUPLICATES_ENABLED)) {
        tagPassthroughDuplicates(childOutput, groupByAliases)
      } else {
        childOutput
      }

    val output = if (hasDuplicateGroupingSets) {
      val gpos = AttributeReference("_gen_grouping_pos", IntegerType, false)()
      taggedChildOutput ++ groupByAttrs.map(_.newInstance()) :+ gid :+ gpos
    } else {
      taggedChildOutput ++ groupByAttrs.map(_.newInstance()) :+ gid
    }
    Expand(projections, output, Project(childOutput ++ groupByAliases, child))
  }

  /**
   * Tags child output attributes that will be duplicated in the Expand output with
   * `__is_duplicate` metadata.
   *
   * When a `groupByAlias` wraps a simple attribute (e.g., `Alias(c1#0, "c1")`), the
   * Expand output contains both the pass-through child attribute (`c1#0`) and a new
   * grouping instance created via `newInstance()` (e.g., `c1#5`). Both share the same
   * name, which causes `AMBIGUOUS_REFERENCE` errors during name-based resolution.
   *
   * By tagging the pass-through copy with `__is_duplicate`,
   * `AttributeSeq.getCandidatesForResolution` filters it out when multiple candidates
   * match by name, allowing the produced grouping attribute to be resolved instead.
   * ExprId-based resolution (used for already-resolved expressions like aggregate
   * functions) is unaffected by this metadata.
   *
   * Only child attributes whose ExprId matches a `groupByAlias` child that is a simple
   * `Attribute` are tagged. Complex grouping expressions (e.g., `c1 + 1`) produce
   * aliases with different names than any child column, so no name conflict arises.
   */
  private def tagPassthroughDuplicates(
      childOutput: Seq[Attribute],
      groupByAliases: Seq[Alias]): Seq[Attribute] = {
    val duplicatedExprIds = new java.util.HashSet[ExprId](groupByAliases.size)
    groupByAliases.foreach {
      case Alias(attr: Attribute, _) => duplicatedExprIds.add(attr.exprId)
      case _ =>
    }

    if (!duplicatedExprIds.isEmpty) {
      childOutput.map { attr =>
        if (duplicatedExprIds.contains(attr.exprId)) {
          attr.withMetadata(new MetadataBuilder()
            .withMetadata(attr.metadata)
            .putNull("__is_duplicate")
            .build())
        } else {
          attr
        }
      }
    } else {
      childOutput
    }
  }
}

/**
 * Apply a number of projections to every input row, hence we will get multiple output rows for
 * an input row.
 *
 * @param projections to apply
 * @param output of all projections.
 * @param child operator.
 */
case class Expand(
    projections: Seq[Seq[Expression]],
    output: Seq[Attribute],
    child: LogicalPlan) extends UnaryNode {
  @transient
  override lazy val references: AttributeSet =
    AttributeSet(projections.flatten.flatMap(_.references))

  override def maxRows: Option[Long] = child.maxRows match {
    case Some(m) =>
      val n = BigInt(m) * projections.length
      if (n.isValidLong) Some(n.toLong) else None
    case _ => None
  }
  override def maxRowsPerPartition: Option[Long] = child.maxRowsPerPartition match {
    case Some(m) =>
      val n = BigInt(m) * projections.length
      if (n.isValidLong) Some(n.toLong) else None
    case _ => maxRows
  }

  override def metadataOutput: Seq[Attribute] = Nil

  override def producedAttributes: AttributeSet = AttributeSet(output diff child.output)

  // This operator can reuse attributes (for example making them null when doing a roll up) so
  // the constraints of the child may no longer be valid.
  override protected lazy val validConstraints: ExpressionSet = ExpressionSet()

  override protected def withNewChildInternal(newChild: LogicalPlan): Expand =
    copy(child = newChild)
}

/**
 * A logical offset, which may removing a specified number of rows from the beginning of the
 * output of child logical plan.
 *
 * Note that, like [[GlobalLimit]], we can not make it inherit [[OrderPreservingUnaryNode]] due to
 * the different strategy of physical plan. An offset that is not the root reads its child through
 * a single-partition shuffle exchange, whose reader fetches blocks in random order. That breaks
 * an ordering that holds only within each partition, which InsertSortForLimitAndOffset does not
 * restore after the shuffle. An offset at the root, planned as CollectLimitExec, reads the
 * partitions in order when it collects its result through `executeCollect`, so it keeps an
 * ordering that holds across partitions. That is why it reports the output ordering of its child
 * only when that ordering holds across the partitions of the child read in order, see
 * `Offset.layout`. CollectLimitExec runs through `doExecute` instead in other reads, such as when
 * a cache is built from it, Dataset.checkpoint or localCheckpoint runs it, Dataset.toLocalIterator
 * or PySpark's DataFrame.toLocalIterator reads it, the Arrow batch conversion that PySpark's
 * toPandas uses reads it, or Spark Connect returns its result while adaptive execution wraps the
 * plan. It then reads a child with one partition as it is, which keeps that partition's order, but
 * it moves the rows of a child with more than one partition into one partition through a shuffle,
 * in the order in which its reader fetches the blocks, before it skips the first rows.
 *
 * TODO: Two kinds of single-partition reads can still lose an ordering that an offset reports.
 * Keeping the partition order on them is left to a follow-up: (1) the read of a non-root offset
 * that InsertSortForLimitAndOffset does not sort again, such as that of an offset of a local sort
 * by a strict prefix of the keys of a range repartition, or that of an offset over a checkpoint
 * or a foreachBatch DataFrame whose layout comes from the plan that produced its rows, and every
 * such read when spark.sql.orderingAwareLimitOffset is false, or when the rule would sort it by row
 * position and spark.sql.legacy.orderingAwareLimitOffset.ignoreSortedInputWithoutGlobalSort is
 * true; (2) the read of a root offset over a child with more than one partition that runs through
 * CollectLimitExec.doExecute rather than executeCollect, such as for a cache build,
 * Dataset.checkpoint or Dataset.localCheckpoint.
 */
case class Offset(offsetExpr: Expression, child: LogicalPlan)
  extends UnaryNode with AliasAwareQueryOutputOrdering[LogicalPlan] {
  override def output: Seq[Attribute] = child.output
  override def maxRows: Option[Long] = {
    import scala.math.max
    offsetExpr match {
      case IntegerLiteral(offset) => child.maxRows.map { x => max(x - offset, 0) }
      case _ => None
    }
  }

  override protected def outputExpressions: Seq[NamedExpression] = child.output
  // The output ordering of the child, when all of it holds across the partitions of the child.
  // With the legacy flag, it is reported in any case, as Offset reported it when it was an
  // OrderPreservingUnaryNode, whose ordering is computed the same way. When only a leading part of
  // it holds, as for a local sort by `a` and `c` of rows range partitioned by `a` and `b`, the
  // offset reports no ordering rather than that part. A non-root offset reads its child through a
  // single-partition shuffle, and InsertSortForLimitAndOffset sorts the rows again only for inputs
  // that it recognizes as sorted across partitions, which such an input need not be. A sort above
  // the offset, or the sort of a write, that the part satisfies could then be removed while the
  // rows arrive out of order. The cost is that, for such an input, a sort by that part above the
  // offset, or the sort of a write that requires it, stays and sorts the rows in a single task, and
  // an offset that ran at the root because that sort was removed now first reads its child into
  // one partition through a shuffle, so it can skip other rows than before.
  override protected def orderingExpressions: Seq[SortOrder] = {
    val ordering = child.outputOrdering
    if (conf.getConf(SQLConf.LEGACY_OFFSET_INHERITS_LOCAL_ORDERING) ||
        Offset.holdsAcross(ordering, childLayout)) {
      ordering
    } else {
      Nil
    }
  }

  // Memoized, so that each node finds the layout of its child once.
  @transient private lazy val childLayout: Option[Offset.PartitionLayout] = Offset.layout(child)

  override protected def withNewChildInternal(newChild: LogicalPlan): Offset =
    copy(child = newChild)

  override val nodePatterns: Seq[TreePattern] = Seq(OFFSET)
}

object Offset {
  /**
   * How the rows of a plan are laid out across its partitions, read one partition after another.
   * It does not depend on the output ordering of the plan, which holds within each partition, and
   * tells which of the orderings that hold within each partition also hold across them.
   */
  private[sql] sealed trait PartitionLayout {
    /** Applies `f` to each sort order of the layout, as when its attributes are replaced. */
    def mapKeys(f: SortOrder => SortOrder): PartitionLayout
  }

  /** All the rows are in one partition, so each ordering of the partition holds across them. */
  private[sql] case object OnePartition extends PartitionLayout {
    override def mapKeys(f: SortOrder => SortOrder): PartitionLayout = this
  }

  /**
   * The rows are range partitioned by `keys`: read one partition after another, the partitions
   * hold consecutive ranges of the rows in `keys` order, so no row of a partition comes after a
   * row of a later partition, and an ordering that is a prefix of the keys holds across the
   * partitions. `exact` is true when the rows that are equal by `keys` also share a partition, so
   * that an ordering that extends the keys holds across the partitions too. It is false when the
   * keys are only a prefix of the keys that place the rows, as for a global sort that keeps the
   * partitions of a child range partitioned by longer keys, or after a [[Project]] that does not
   * output a later key.
   */
  private[sql] case class RangeKeys(keys: Seq[SortOrder], exact: Boolean)
    extends PartitionLayout {
    override def mapKeys(f: SortOrder => SortOrder): PartitionLayout = RangeKeys(keys.map(f), exact)
  }

  /**
   * Whether two sort orders sort the rows the same way: in the same direction and null ordering,
   * by an expression that both know the rows are sorted by. Unlike `SortOrder.satisfies`, this
   * compares every spelling of both orders, such as a column and its alias.
   */
  private[sql] def sameOrder(a: SortOrder, b: SortOrder): Boolean =
    a.direction == b.direction && a.nullOrdering == b.nullOrdering &&
      a.children.exists(x => b.children.exists(x.semanticEquals))

  /** Whether the ordering `p` is a prefix of the ordering `q`, comparing them by `sameOrder`. */
  private[sql] def isOrderPrefix(p: Seq[SortOrder], q: Seq[SortOrder]): Boolean =
    p.length <= q.length && p.zip(q).forall { case (x, y) => sameOrder(x, y) }

  /**
   * Whether `ordering`, which holds within each partition of rows laid out across partitions as
   * `layout`, holds across the partitions: when there is one partition, when the ordering is a
   * prefix of the range keys, or when it extends exact range keys, as the rows that are equal by
   * the keys share a partition.
   */
  private[sql] def holdsAcross(
      ordering: Seq[SortOrder],
      layout: Option[PartitionLayout]): Boolean = {
    ordering.nonEmpty && layout.exists {
      case OnePartition => true
      case RangeKeys(keys, exact) => keys.nonEmpty &&
        (isOrderPrefix(ordering, keys) || (exact && isOrderPrefix(keys, ordering)))
    }
  }

  /**
   * Returns how the rows of `plan` are laid out across its partitions, if that is known. They are
   * in one partition after a repartition or a coalesce into one partition, after an offset of a
   * positive number of rows, which is planned to return one partition, and after an aggregate
   * without grouping keys or a window without partition keys, which are planned to read all the
   * rows of their child as one partition. An offset of 0 rows is planned as its child, so it has
   * the layout of its child, and so has an offset whose number of rows is not a literal yet. The
   * rows are range partitioned by the keys of a range repartition, which are exact, and by the keys
   * of a global sort, which are not: the global sort can keep the partitions of a child that is
   * range partitioned by longer keys, which satisfies its ordering, so the rows that are equal by
   * its keys can be in several partitions. That holds also for a global sort directly under a local
   * sort that it does not satisfy, until RemoveRedundantSorts turns it into a range repartition by
   * exactly its keys. That rule does so before it removes the sorts that it finds redundant, so
   * that it reads the exact keys. The layout is followed through local sorts, and through
   * projections and generators, which keep the range keys up to the first one they do not output,
   * and through the operators that keep the rows in their partitions and in their order: the
   * order-preserving operators, samples and metric collections. It is not followed through such
   * an operator whose expressions hold an IN or a correlated EXISTS subquery, as a filter by
   * `a IN (SELECT ...)` does: a later optimizer batch than the one that removes redundant sorts
   * turns the subquery into a join that replaces the operator or sits below it, and the planning
   * of that join can move the rows between partitions again. The operators that lay out their own
   * rows keep their layout when they or the operators below them hold such a subquery, as the
   * join is placed below them. The one exception is an aggregate with an IN subquery of the result
   * of an aggregate function, as in `sum(a) IN (SELECT ...)`, which gets the join above it, but
   * without grouping keys it returns a single row. A leaf reports its own layout. The layout is
   * not known after other operators, such as an aggregate with grouping keys or a window with
   * partition keys, whose planning can move the rows between partitions. A global limit also
   * returns one partition, but it is not treated as one: once a query stage below it shows that it
   * keeps every row, adaptive execution removes it, and its shuffle with it.
   */
  private[sql] def layout(plan: LogicalPlan): Option[PartitionLayout] = plan match {
    case r: Repartition if r.numPartitions == 1 => Some(OnePartition)
    case r: RepartitionByExpression if r.optNumPartitions.contains(1) => Some(OnePartition)
    // Planned as GlobalLimitExec, which reads its child as one partition, or at the root as
    // CollectLimitExec, whose output is one partition.
    case Offset(IntegerLiteral(offset), _) if offset > 0 => Some(OnePartition)
    // Both require all the rows of their child in one partition, as AllTuples, and return it.
    case a: Aggregate if a.groupingExpressions.isEmpty => Some(OnePartition)
    // TODO: Once EliminateSorts removes the only local sorts that read the columns of such a
    // window, ColumnPruning removes the window in the RewriteSubquery batch, after
    // RemoveRedundantSorts and V1Writes have read the ordering of an offset above it, so the rows
    // can come back out of the requested order. Keeping this case correct is left to a follow-up.
    case w: Window if w.partitionSpec.isEmpty => Some(OnePartition)
    case Sort(order, true, _, _) => Some(RangeKeys(order, exact = false))
    case r: RepartitionByExpression if r.partitionExpressions.nonEmpty &&
        r.partitionExpressions.forall(_.isInstanceOf[SortOrder]) =>
      Some(RangeKeys(r.partitionExpressions.map(_.asInstanceOf[SortOrder]), exact = true))
    // The operators above lay out their own rows, and the ones below follow the layout of their
    // child. RewritePredicateSubquery, which runs after RemoveRedundantSorts, turns an IN or
    // correlated EXISTS subquery of each of the operators below into a join that replaces the
    // operator or sits below it.
    // TODO: When the planner broadcasts the subquery side, the join keeps the rows in their
    // partitions, but the sort above the offset stays, and the offset reads its child through a
    // single-partition shuffle. InsertSortForLimitAndOffset sorts that read again when the join
    // reports a range partitioning and an ordering that starts with its keys, as over a range, but
    // not over a checkpoint, a cache or a foreachBatch DataFrame whose scan reports no range
    // partitioning, so such an offset can skip other rows than at the root. Keeping the partition
    // order on that read is part of the follow-up named in the TODO of the Offset scaladoc.
    case u: UnaryNode if u.expressions.exists(SubqueryExpression.hasInOrCorrelatedExistsSubquery) =>
      None
    // An offset of 0 rows is planned as its child. An offset by a number of rows that is not a
    // literal yet may return one partition instead, where every ordering that holds across the
    // partitions of the child holds too.
    case o: Offset => layout(o.child)
    case Sort(_, false, child, _) => layout(child)
    case p: Project => layout(p.child).flatMap(projectLayout(p.projectList, p.child, _))
    // GenerateExec reads the partitions of its child and keeps the rows in their order, each
    // followed by the rows it generates for it.
    case g: Generate => layout(g.child).flatMap(projectLayout(g.requiredChildOutput, g.child, _))
    case p: OrderPreservingUnaryNode => layout(p.child)
    // SampleExec and CollectMetricsExec read the partitions of their child and keep the order of
    // the rows they return.
    case s: Sample => layout(s.child)
    case c: CollectMetrics => layout(c.child)
    case l: LeafNode => l.partitionLayout
    case _ => None
  }

  // Maps the layout of `child` through an operator that outputs `outputs` from each of its rows,
  // as the alias-aware output ordering of a Project of `outputs` maps the ordering of `child`:
  // range keys up to the first one that it does not output, exact only if it outputs all of them.
  private def projectLayout(
      outputs: Seq[NamedExpression],
      child: LogicalPlan,
      layout: PartitionLayout): Option[PartitionLayout] = layout match {
    case OnePartition => Some(OnePartition)
    case RangeKeys(keys, exact) =>
      val projected = Project(outputs, Sort(keys, global = false, child)).outputOrdering
      if (projected.isEmpty) {
        None
      } else {
        Some(RangeKeys(projected, exact && projected.length == keys.length))
      }
  }
}

/**
 * A logical plan node for creating a pivot, which will later be converted to a [[Project]]
 * or an [[Aggregate]] during the query analysis.
 *
 * @param groupByExprsOpt A sequence of group by expressions. This field should be None if coming
 *                        from SQL, in which group by expressions are not explicitly specified.
 * @param pivotColumn     The pivot column.
 * @param pivotValues     A sequence of values for the pivot column.
 * @param aggregates      The aggregation expressions, each with or without an alias.
 * @param child           Child operator
 */
case class Pivot(
    groupByExprsOpt: Option[Seq[NamedExpression]],
    pivotColumn: Expression,
    pivotValues: Seq[Expression],
    aggregates: Seq[Expression],
    child: LogicalPlan) extends UnaryNode {
  override lazy val resolved = false // Pivot will be replaced after being resolved.
  override def output: Seq[Attribute] = {
    val pivotAgg = aggregates match {
      case agg :: Nil =>
        pivotValues.map(value => AttributeReference(value.toString, agg.dataType)())
      case _ =>
        pivotValues.flatMap { value =>
          aggregates.map(agg => AttributeReference(s"${value}_${agg.sql}", agg.dataType)())
        }
    }
    groupByExprsOpt.getOrElse(Seq.empty).map(_.toAttribute) ++ pivotAgg
  }
  override def metadataOutput: Seq[Attribute] = Nil
  final override val nodePatterns: Seq[TreePattern] = Seq(PIVOT)

  override protected def withNewChildInternal(newChild: LogicalPlan): Pivot = copy(child = newChild)
}

/**
 * A logical plan node for transpose, which will later be converted to a [[LocalRelation]]
 * at ReplaceTranspose during the query optimization.
 *
 * The result of the transpose operation is held in the `data` field, and the corresponding
 * schema is stored in the `output` field. The `Transpose` node does not depend on any child
 * logical plans after the data has been collected and transposed.
 *
 * @param output A sequence of output attributes representing the schema of the transposed data.
 * @param data A sequence of [[InternalRow]] containing the transposed data.
 */
case class Transpose(
    output: Seq[Attribute],
    data: Seq[InternalRow] = Nil
) extends LeafNode {
  final override val nodePatterns: Seq[TreePattern] = Seq(TRANSPOSE)
}


/**
 * A logical plan node for creating an Unpivot, which will later be converted to an [[Expand]]
 * during the query analysis.
 *
 * Either ids or values array must be set. The ids array can be empty,
 * the values array must not be empty if not None.
 *
 * A None ids array will be replaced during analysis with all resolved outputs of child except
 * the values. This expansion allows to easily select all non-value columns as id columns.
 *
 * A None values array will be replaced during analysis with all resolved outputs of child except
 * the ids. This expansion allows to easily unpivot all non-id columns.
 *
 * @see `org.apache.spark.sql.catalyst.analysis.Analyzer.ResolveUnpivot`
 *
 * Multiple columns can be unpivoted in one row by providing multiple value column names
 * and the same number of unpivot value expressions:
 * {{{
 *   // one-dimensional value columns
 *   Unpivot(
 *     Some(Seq("id")),
 *     Some(Seq(
 *       Seq("val1"),
 *       Seq("val2")
 *     )),
 *     None,
 *     "var",
 *     Seq("val")
 *   )
 *
 *   // two-dimensional value columns
 *   Unpivot(
 *     Some(Seq("id")),
 *     Some(Seq(
 *       Seq("val1.1", "val1.2"),
 *       Seq("val2.1", "val2.2")
 *     )),
 *     None,
 *     "var",
 *     Seq("val1", "val2")
 *   )
 * }}}
 *
 * The variable column will contain the name of the unpivot value while the value columns contain
 * the unpivot values. Multi-dimensional unpivot values can be given `aliases`:
 * }}}
 *   // two-dimensional value columns with aliases
 *   Unpivot(
 *     Some(Seq("id")),
 *     Some(Seq(
 *       Seq("val1.1", "val1.2"),
 *       Seq("val2.1", "val2.2")
 *     )),
 *     Some(Seq(
 *       Some("val1"),
 *       Some("val2")
 *     )),
 *     "var",
 *     Seq("val1", "val2")
 *   )
 * }}}
 *
 * All "value" columns must share a least common data type. Unless they are the same data type,
 * all "value" columns are cast to the nearest common data type. For instance,
 * types `IntegerType` and `LongType` are cast to `LongType`, while `IntegerType` and `StringType`
 * do not have a common data type and `unpivot` fails with an `AnalysisException`.
 *
 * @see `org.apache.spark.sql.catalyst.analysis.TypeCoercionBase.UnpivotCoercion`
 *
 * @param ids                Id columns
 * @param values             Value columns to unpivot
 * @param aliases            Optional aliases for values
 * @param variableColumnName Name of the variable column
 * @param valueColumnNames   Names of the value columns
 * @param child              Child operator
 */
case class Unpivot(
    ids: Option[Seq[NamedExpression]],
    values: Option[Seq[Seq[NamedExpression]]],
    aliases: Option[Seq[Option[String]]],
    variableColumnName: String,
    valueColumnNames: Seq[String],
    child: LogicalPlan) extends UnresolvedUnaryNode {
  // There should be no code path that creates `Unpivot` with both set None
  assert(ids.isDefined || values.isDefined, "at least one of `ids` and `values` must be defined")

  override def metadataOutput: Seq[Attribute] = Nil
  final override val nodePatterns: Seq[TreePattern] = Seq(UNPIVOT)

  override protected def withNewChildInternal(newChild: LogicalPlan): Unpivot =
    copy(child = newChild)

  def canBeCoercioned: Boolean = values.exists(_.nonEmpty) &&
    values.exists(_.forall(_.forall(_.resolved))) &&
    // values are coerced by position, so every value group must have one value per value column,
    // otherwise CheckAnalysis reports UNPIVOT_VALUE_SIZE_MISMATCH
    values.exists(_.forall(_.length == valueColumnNames.length)) &&
    // when no ids are given, values must be Attributes (column names) to allow detecting ids
    // coercion will add aliases, would disallow detecting ids, so defer coercion after id detection
    ids.exists(_.forall(_.resolved))

  def valuesTypeCoercioned: Boolean = canBeCoercioned &&
    // all inner values at position idx must have the same data type, ignoring nullability;
    // UnpivotTransformer merges the nullability of the values into the value column
    values.get.head.zipWithIndex.forall { case (v, idx) =>
      values.get.tail.forall(vals => DataTypeUtils.sameType(vals(idx).dataType, v.dataType))
    }

}

/**
 * Optional user-supplied names for the three columns appended by [[BinBy]]. A `None` falls back
 * to the default name (`bin_start`, `bin_end`, `bin_distribute_ratio`) when the output schema is
 * constructed during analysis.
 */
case class BinByOutputAliases(
    binStart: Option[String] = None,
    binEnd: Option[String] = None,
    binRatio: Option[String] = None) {
  def effectiveBinStart: String = binStart.getOrElse("bin_start")
  def effectiveBinEnd: String = binEnd.getOrElse("bin_end")
  def effectiveBinRatio: String = binRatio.getOrElse("bin_distribute_ratio")
}

object BinByOutputAliases {
  val empty: BinByOutputAliases = BinByOutputAliases()
}

/**
 * Unresolved counterpart of [[BinBy]] produced by the parser and DataFrame API. Column positions
 * accept expressions; `ResolveBinBy` requires them to resolve to top-level attributes. It also
 * enforces type and foldability constraints and rewrites this into a resolved [[BinBy]].
 *
 * @param binWidthExpr       Bin-width expression (DAY-TIME INTERVAL).
 * @param rangeStartCol      Expression for the row's measurement-window start column.
 * @param rangeEndCol        Expression for the row's measurement-window end column.
 * @param originExpr         Optional alignment anchor expression (`ALIGN TO` clause). `None`
 *                           when the clause is omitted; `ResolveBinBy` defaults the resolved
 *                           plan's origin to `1970-01-01 00:00:00`.
 * @param distributeColumns  Expressions for values to proportionally redistribute across sub-rows.
 * @param outputAliases      Optional renames for the three appended output columns.
 * @param child              Input relation.
 */
case class UnresolvedBinBy(
    binWidthExpr: Expression,
    rangeStartCol: Expression,
    rangeEndCol: Expression,
    originExpr: Option[Expression],
    distributeColumns: Seq[Expression],
    outputAliases: BinByOutputAliases,
    child: LogicalPlan) extends UnresolvedUnaryNode {

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_BIN_BY)

  override protected def withNewChildInternal(newChild: LogicalPlan): UnresolvedBinBy =
    copy(child = newChild)
}

/**
 * Aligns range-typed rows to fixed-width bin boundaries by splitting any row whose
 * `[range_start, range_end)` crosses a boundary and proportionally redistributing values in
 * `distributeColumns` across the resulting sub-ranges. Emits one or more output rows per input row
 * plus three appended columns with default names `bin_start`, `bin_end`, `bin_distribute_ratio`.
 *
 * Bin boundaries align to `originMicros + k * binWidthMicros` for integer `k`.
 * For `TIMESTAMP` (LTZ) inputs the boundary arithmetic uses civil-time in the session zone for
 * multi-day bins; sub-day LTZ bins and `TIMESTAMP_NTZ` bins use UTC microsecond arithmetic.
 *
 * @param binWidthMicros      Bin width in microseconds: the folded value of the day-time interval
 *                            `BIN WIDTH` expression. Always positive.
 * @param rangeStart          Resolved attribute holding each row's window-start timestamp.
 * @param rangeEnd            Resolved attribute holding each row's window-end timestamp.
 * @param originMicros        Alignment anchor in microseconds since the epoch: the folded value of
 *                            `ALIGN TO`, or the type-specific default when the clause is omitted.
 * @param distributeColumns   Resolved input columns to proportionally redistribute. Read by the
 *                            operator to compute the rescaled values; not part of `output`.
 * @param scaledDistributeColumns
 *                            Produced output attributes holding the rescaled values (fresh
 *                            `ExprId`s, same names/types as `distributeColumns`); they replace
 *                            `distributeColumns` in `output`.
 * @param appendedAttributes  The three output attributes appended after the child columns.
 * @param child               Input relation.
 * @param timeZoneId          Captured session local time zone for LTZ inputs; `None` for NTZ.
 *                            Required when `rangeStart.dataType` is `TimestampType`; must be
 *                            `None` when it is `TimestampNTZType`.
 */
case class BinBy(
    binWidthMicros: Long,
    rangeStart: Attribute,
    rangeEnd: Attribute,
    originMicros: Long,
    distributeColumns: Seq[Attribute],
    scaledDistributeColumns: Seq[Attribute],
    appendedAttributes: Seq[Attribute],
    child: LogicalPlan,
    timeZoneId: Option[String])
  extends UnaryNode {

  assert(timeZoneId.isDefined == rangeStart.dataType.isInstanceOf[TimestampType],
    s"timeZoneId must be set iff rangeStart is TIMESTAMP (LTZ); got rangeStart.dataType=" +
      s"${rangeStart.dataType}, timeZoneId=$timeZoneId")

  assert(distributeColumns.length == scaledDistributeColumns.length,
    "BinBy requires one scaled attribute per DISTRIBUTE column, got " +
      s"${distributeColumns.length} distribute columns and " +
      s"${scaledDistributeColumns.length} scaled attributes")

  // In `output`, each DISTRIBUTE input is replaced by its scaled produced counterpart.
  private lazy val distributeReplacements: AttributeMap[Attribute] =
    AttributeMap(distributeColumns.zip(scaledDistributeColumns))

  override def output: Seq[Attribute] =
    child.output.map(a => distributeReplacements.getOrElse(a, a)) ++ appendedAttributes

  override def producedAttributes: AttributeSet =
    AttributeSet(scaledDistributeColumns ++ appendedAttributes)

  override protected def stringArgs: Iterator[Any] = {
    BinBy.explainStringArgs(
      rangeStart = rangeStart,
      rangeEnd = rangeEnd,
      binWidthMicros = binWidthMicros,
      originMicros = originMicros,
      distributeColumns = distributeColumns,
      scaledDistributeColumns = scaledDistributeColumns,
      appendedAttributes = appendedAttributes,
      timeZoneId = timeZoneId)
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(BIN_BY)

  override protected def withNewChildInternal(newChild: LogicalPlan): BinBy =
    copy(child = newChild)
}

object BinBy {

  // Builds the `stringArgs` for EXPLAIN. LTZ formats `alignTo` in the captured zone and appends
  // `zone=`, NTZ formats in UTC and omits it.
  private[sql] def explainStringArgs(
      rangeStart: Attribute,
      rangeEnd: Attribute,
      binWidthMicros: Long,
      originMicros: Long,
      distributeColumns: Seq[Attribute],
      scaledDistributeColumns: Seq[Attribute],
      appendedAttributes: Seq[Attribute],
      timeZoneId: Option[String]): Iterator[Any] = {
    val maxFields = SQLConf.get.maxToStringFields
    val fmt = TimestampFormatter.getFractionFormatter(
      DateTimeUtils.getZoneId(timeZoneId.getOrElse("UTC")))

    def refs(attrs: Seq[Attribute]): String = {
      truncatedString(attrs.map(_.simpleString(maxFields)), "[", ", ", "]", maxFields)
    }

    Iterator(
      s"range=[${rangeStart.simpleString(maxFields)}, ${rangeEnd.simpleString(maxFields)}]",
      "binWidth=" + IntervalUtils.toDayTimeIntervalString(
        binWidthMicros, IntervalStringStyles.ANSI_STYLE,
        DayTimeIntervalType.DAY, DayTimeIntervalType.SECOND),
      s"alignTo=${fmt.format(originMicros)}",
      s"distribute=${refs(distributeColumns)}",
      s"scaledDistribute=${refs(scaledDistributeColumns)}",
      s"appends=${refs(appendedAttributes)}") ++
      timeZoneId.map(z => s"zone=$z")
  }
}

/**
 * How a column in the GAP FILL `FILL` clause is filled in the rows that GAP FILL adds.
 */
sealed trait GapFillMethod

object GapFillMethod {
  case object Linear extends GapFillMethod
  case object ForwardFill extends GapFillMethod
  case object BackwardFill extends GapFillMethod
  /** Fills with a fixed value. */
  case class Constant(value: Expression) extends GapFillMethod
  case object Null extends GapFillMethod
}

/**
 * One entry of the GAP FILL `FILL` clause. It holds the column and how it is filled. For example,
 * `FILL (status CONSTANT upper('unknown'))` gives
 * `GapFillColumn('status, Constant('upper('unknown')))`.
 *
 * It is an [[Expression]] whose children are the column and the CONSTANT value, like
 * [[Assignment]], so that plan walkers such as `QueryPlan.expressions` and
 * `transformExpressions` reach both. A tuple or a plain case class would hide them from the
 * analyzer.
 */
case class GapFillColumn(column: Expression, method: GapFillMethod)
  extends Expression with Unevaluable {
  override def children: Seq[Expression] = method match {
    case GapFillMethod.Constant(value) => Seq(column, value)
    case _ => Seq(column)
  }
  override def nullable: Boolean = false
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): GapFillColumn = method match {
    case GapFillMethod.Constant(_) =>
      copy(column = newChildren.head, method = GapFillMethod.Constant(newChildren(1)))
    case _ => copy(column = newChildren.head)
  }
}

/**
 * An output column that GAP FILL adds when it is asked for with BIN_START or IS_GENERATED.
 * `alias` is the name given with AS. `None` requests the default name, `bin_start` or
 * `is_generated`.
 */
case class GapFillOutputColumn(alias: Option[String])

/**
 * Unresolved counterpart of the GAP FILL relation operator, produced by the parser.
 * `binStart` and `isGenerated` are set only when the BIN_START or IS_GENERATED column is
 * requested.
 */
case class UnresolvedGapFill(
    partitionColumns: Seq[Expression],
    timeColumn: Expression,
    binWidthExpr: Expression,
    originExpr: Option[Expression],
    rangeStartExpr: Option[Expression],
    rangeEndExpr: Option[Expression],
    fillColumns: Seq[GapFillColumn],
    maxGapExpr: Option[Expression],
    binStart: Option[GapFillOutputColumn],
    isGenerated: Option[GapFillOutputColumn],
    child: LogicalPlan) extends UnresolvedUnaryNode {
  require(rangeStartExpr.isDefined == rangeEndExpr.isDefined,
    "The GAP FILL range has both bounds, or neither.")

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_GAP_FILL)

  override protected def withNewChildInternal(newChild: LogicalPlan): UnresolvedGapFill =
    copy(child = newChild)
}

/**
 * A logical plan node for creating a logical limit, which is split into two separate logical nodes:
 * a [[LocalLimit]], which is a partition local limit, followed by a [[GlobalLimit]].
 *
 * This muds the water for clean logical/physical separation, and is done for better limit pushdown.
 * In distributed query processing, a non-terminal global limit is actually an expensive operation
 * because it requires coordination (in Spark this is done using a shuffle).
 *
 * In most cases when we want to push down limit, it is often better to only push some partition
 * local limit. Consider the following:
 *
 *   GlobalLimit(Union(A, B))
 *
 * It is better to do
 *   GlobalLimit(Union(LocalLimit(A), LocalLimit(B)))
 *
 * than
 *   Union(GlobalLimit(A), GlobalLimit(B)).
 *
 * So we introduced LocalLimit and GlobalLimit in the logical plan node for limit pushdown.
 */
object Limit {
  def apply(limitExpr: Expression, child: LogicalPlan): UnaryNode = {
    GlobalLimit(limitExpr, LocalLimit(limitExpr, child))
  }

  def unapply(p: GlobalLimit): Option[(Expression, LogicalPlan)] = {
    p match {
      case GlobalLimit(le1, LocalLimit(le2, child)) if le1 == le2 => Some((le1, child))
      case _ => None
    }
  }
}

/**
 * A global (coordinated) limit. This operator can emit at most `limitExpr` number in total.
 *
 * See [[Limit]] for more information.
 *
 * Note that, we can not make it inherit [[OrderPreservingUnaryNode]] due to the different strategy
 * of physical plan. The output ordering of child will be broken if a shuffle exchange comes in
 * between the child and global limit, due to the fact that shuffle reader fetches blocks in random
 * order.
 */
case class GlobalLimit(limitExpr: Expression, child: LogicalPlan) extends UnaryNode {
  override def output: Seq[Attribute] = {
    val base = child.output
    if (isStateful) WidenStatefulOpNullability.widenOutputForStatefulOp(base) else base
  }
  override def maxRows: Option[Long] = {
    limitExpr match {
      case IntegerLiteral(limit) => Some(limit)
      case _ => None
    }
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(LIMIT)

  override protected def withNewChildInternal(newChild: LogicalPlan): GlobalLimit =
    copy(child = newChild)

  override def isStateful: Boolean = child.isStreaming
}

/**
 * A partition-local (non-coordinated) limit. This operator can emit at most `limitExpr` number
 * of tuples on each physical partition.
 *
 * See [[Limit]] for more information.
 */
case class LocalLimit(limitExpr: Expression, child: LogicalPlan) extends OrderPreservingUnaryNode {
  override def output: Seq[Attribute] = child.output

  override def maxRowsPerPartition: Option[Long] = {
    limitExpr match {
      case IntegerLiteral(limit) => Some(limit)
      case _ => None
    }
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(LIMIT)

  override protected def withNewChildInternal(newChild: LogicalPlan): LocalLimit =
    copy(child = newChild)
}

/**
 * Logical node that represents the LIMIT ALL operation. This operation is usually no-op and exists
 * to provide compatability with other databases. However, in case of recursive CTEs, Limit nodes
 * serve another purpose, to override the default row limit which is determined by a flag. As a
 * result, LIMIT ALL should also be used to completely negate the row limit, which is exactly what
 * this node is used for.
 */
case class LimitAll(child: LogicalPlan) extends UnaryNode {
  override def output: Seq[Attribute] = child.output

  final override val nodePatterns: Seq[TreePattern] = Seq(LIMIT)

  override protected def withNewChildInternal(newChild: LogicalPlan): LimitAll =
    copy(child = newChild)
}

object OffsetAndLimit {
  def unapply(p: GlobalLimit): Option[(Int, Int, LogicalPlan)] = {
    p match {
      // Optimizer pushes local limit through offset, so we need to match the plan this way.
      case GlobalLimit(IntegerLiteral(globalLimit),
             Offset(IntegerLiteral(offset),
               LocalLimit(IntegerLiteral(localLimit), child)))
          if globalLimit + offset == localLimit =>
        Some((offset, globalLimit, child))
      case _ => None
    }
  }
}

object LimitAndOffset {
  def unapply(p: Offset): Option[(Int, Int, LogicalPlan)] = {
    p match {
      case Offset(IntegerLiteral(offset), Limit(IntegerLiteral(limit), child)) =>
        Some((limit, offset, child))
      case _ => None
    }
  }
}

/**
 * This is similar with [[Limit]] except:
 *
 * - It does not have plans for global/local separately because currently there is only single
 *   implementation which initially mimics both global/local tails. See
 *   `org.apache.spark.sql.execution.CollectTailExec` and
 *   `org.apache.spark.sql.execution.CollectLimitExec`
 *
 * - Currently, this plan can only be a root node.
 */
case class Tail(limitExpr: Expression, child: LogicalPlan) extends OrderPreservingUnaryNode {
  override def output: Seq[Attribute] = child.output
  override def maxRows: Option[Long] = {
    limitExpr match {
      case IntegerLiteral(limit) => Some(limit)
      case _ => None
    }
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): Tail = copy(child = newChild)
}

/**
 * Aliased subquery.
 *
 * @param identifier the alias identifier for this subquery.
 * @param child the logical plan of this subquery.
 */
case class SubqueryAlias(
    identifier: AliasIdentifier,
    child: LogicalPlan)
  extends OrderPreservingUnaryNode {

  def alias: String = identifier.name

  override def output: Seq[Attribute] = {
    val qualifierList = identifier.qualifier :+ alias
    child.output.map(_.withQualifier(qualifierList))
  }

  override def metadataOutput: Seq[Attribute] = {
    val canPropagate = if (conf.getConf(SQLConf.SUBQUERY_ALIAS_ALWAYS_PROPAGATE_METADATA_COLUMNS)) {
      true
    } else {
      // Legacy behavior: only propagate metadata columns if child is a LeafNode or SubqueryAlias.
      child.isInstanceOf[LeafNode] || child.isInstanceOf[SubqueryAlias]
    }
    if (canPropagate) {
      val qualifierList = identifier.qualifier :+ alias
      child.metadataOutput.filter(!_.qualifiedAccessOnly).map(_.withQualifier(qualifierList))
    } else {
      Nil
    }
  }

  override def maxRows: Option[Long] = child.maxRows

  override def doCanonicalize(): LogicalPlan = child.canonicalized

  final override val nodePatterns: Seq[TreePattern] = Seq(SUBQUERY_ALIAS)

  override protected def withNewChildInternal(newChild: LogicalPlan): SubqueryAlias =
    copy(child = newChild)
}

object SubqueryAlias {
  def apply(
      identifier: String,
      child: LogicalPlan): SubqueryAlias = {
    SubqueryAlias(AliasIdentifier(identifier), child)
  }

  def apply(
      identifier: String,
      database: String,
      child: LogicalPlan): SubqueryAlias = {
    SubqueryAlias(AliasIdentifier(identifier, Seq(database)), child)
  }

  def apply(
      multipartIdentifier: Seq[String],
      child: LogicalPlan): SubqueryAlias = {
    SubqueryAlias(AliasIdentifier(multipartIdentifier.last, multipartIdentifier.init), child)
  }

  def generateSubqueryName(suffix: String = ""): String = {
    s"__auto_generated_subquery_name$suffix"
  }
}

sealed trait SampleMethod extends Serializable
object SampleMethod {
  /** Row-level sampling (BERNOULLI). Each row independently selected. No I/O savings. */
  case object Bernoulli extends SampleMethod
  /** System-level sampling (SYSTEM). Entire partitions/splits included or skipped. */
  case object System extends SampleMethod
}

object Sample {
  /**
   * Resolves the seed of a sample, generating a random one when the user did not specify one.
   *
   * Generated seeds are non-negative. A pushed-down sample renders its seed into SQL as
   * `REPEATABLE (<seed>)`, and the seed in that grammar does not accept a sign. A
   * user-specified seed is returned unchanged, negative values included.
   */
  def resolveSeed(seed: Option[Long]): Long = {
    // `Utils` in this file is o.a.s.util.collection.Utils, so qualify the one we want here.
    seed.getOrElse(org.apache.spark.util.Utils.random.nextLong() & Long.MaxValue)
  }

  /**
   * Convenience constructor that wraps a concrete seed in [[Some]].
   * Use the case-class constructor directly with [[None]] when no seed
   * was specified and a random seed should be generated at execution time.
   */
  def apply(
      lowerBound: Double,
      upperBound: Double,
      withReplacement: Boolean,
      seed: Long,
      child: LogicalPlan): Sample = {
    new Sample(lowerBound, upperBound, withReplacement, Some(seed), child)
  }

  def apply(
      lowerBound: Double,
      upperBound: Double,
      withReplacement: Boolean,
      seed: Long,
      child: LogicalPlan,
      sampleMethod: SampleMethod): Sample = {
    new Sample(lowerBound, upperBound, withReplacement, Some(seed), child, sampleMethod)
  }
}

/**
 * Sample the dataset.
 *
 * @param lowerBound Lower-bound of the sampling probability (usually 0.0)
 * @param upperBound Upper-bound of the sampling probability. The expected fraction sampled
 *                   will be ub - lb.
 * @param withReplacement Whether to sample with replacement.
 * @param seed the random seed. `Some(seed)` when the user explicitly specified a seed
 *             (SQL `REPEATABLE` clause or programmatic API), `None` when no seed was
 *             specified and a random seed should be generated at execution time.
 * @param child the LogicalPlan
 * @param sampleMethod the sampling method (Bernoulli or System)
 */
case class Sample(
    lowerBound: Double,
    upperBound: Double,
    withReplacement: Boolean,
    seed: Option[Long],
    child: LogicalPlan,
    sampleMethod: SampleMethod = SampleMethod.Bernoulli) extends UnaryNode {

  val eps = RandomSampler.roundingEpsilon
  val fraction = upperBound - lowerBound
  if (withReplacement) {
    require(
      fraction >= 0.0 - eps,
      s"Sampling fraction ($fraction) must be nonnegative with replacement")
  } else {
    require(
      fraction >= 0.0 - eps && fraction <= 1.0 + eps,
      s"Sampling fraction ($fraction) must be on interval [0, 1] without replacement")
  }

  // when withReplacement is true, PoissonSampler is applied in SampleExec,
  // which may output more rows than child.
  override def maxRows: Option[Long] = {
    if (withReplacement) None else child.maxRows
  }
  override def maxRowsPerPartition: Option[Long] = {
    if (withReplacement) None else child.maxRowsPerPartition
  }

  override def output: Seq[Attribute] = child.output

  override protected def withNewChildInternal(newChild: LogicalPlan): Sample =
    copy(child = newChild)
}

/**
 * Returns a new logical plan that dedups input rows.
 */
case class Distinct(child: LogicalPlan) extends UnaryNode {
  override def maxRows: Option[Long] = child.maxRows
  override def output: Seq[Attribute] = {
    val base = child.output
    if (isStateful) WidenStatefulOpNullability.widenOutputForStatefulOp(base) else base
  }
  final override val nodePatterns: Seq[TreePattern] = Seq(DISTINCT_LIKE)
  override protected def withNewChildInternal(newChild: LogicalPlan): Distinct =
    copy(child = newChild)
  // Distinct is rewritten to Aggregate by ReplaceDistinctWithAggregate, hence potentially
  // stateful (same criteria as Aggregate).
  override def isStateful: Boolean = child.isStreaming
}

/**
 * A base interface for [[RepartitionByExpression]] and [[Repartition]]
 */
abstract class RepartitionOperation extends UnaryNode {
  def shuffle: Boolean
  def numPartitions: Int
  override final def maxRows: Option[Long] = child.maxRows
  override def output: Seq[Attribute] = child.output
  final override val nodePatterns: Seq[TreePattern] =
    Seq(REPARTITION_OPERATION) ++ nodePatternsInternal()

  // Subclasses can override this function to provide more TreePatterns.
  def nodePatternsInternal(): Seq[TreePattern] = Seq()

  def partitioning: Partitioning
}

/**
 * Generator for unique Repartition IDs within a query, used to correlate the references of a
 * plan-reuse repartition so they can be materialized once and shared (see
 * [[PlanReusableRepartition]]).
 */
object RepartitionIdGenerator {
  private val curId = new java.util.concurrent.atomic.AtomicLong(1)
  def newRepartitionId: Long = curId.getAndIncrement()
}

/**
 * A trait for repartition operations that support plan reuse. A repartition marked for plan reuse
 * carries a nonzero id that every copy of the same shared body keeps, used to guarantee exchange
 * reuse across references. [[RepartitionByExpression]] is the only implementation, and
 * `ReplaceCTERefWithRepartition` assigns ids only for `forceSkipInline` CTE definitions whose body
 * the lowered plan holds two or more copies of, for definitions whose deterministic body equals
 * such a sealed body, and for definitions, deterministic or not, that the body of such a sealed,
 * unpinned forced definition only selects and that the plan also reads outside that body (see
 * `ReplaceCTERefWithRepartition` for when the last two are not sealed);
 * `ReplaceRepartitionWithCTEReuse` then seals those copies into `CTEReuseRelation` nodes, planned
 * as `CTEReuseExchange`.
 */
trait PlanReusableRepartition extends RepartitionOperation {
  /**
   * Identifier of the shared body this repartition belongs to, used for plan reuse: every copy of
   * one body (for example every reference of one CTE definition) carries the same id.
   * A value of 0 indicates this repartition is not used for plan reuse.
   */
  def repartitionId: Long

  /**
   * Whether this repartition is used for plan reuse (today only for sealed CTE definitions).
   * True when repartitionId is non-zero.
   */
  def isForPlanReuse: Boolean = repartitionId != 0L

  /**
   * Creates a copy of this repartition with a new id.
   */
  def withRepartitionId(newId: Long): PlanReusableRepartition
}

/**
 * Returns a new RDD that has exactly `numPartitions` partitions. Differs from
 * [[RepartitionByExpression]] as this method is called directly by DataFrame's, because the user
 * asked for `coalesce` or `repartition`. [[RepartitionByExpression]] is used when the consumer
 * of the output requires some specific ordering or distribution of the data.
 */
case class Repartition(numPartitions: Int, shuffle: Boolean, child: LogicalPlan)
  extends RepartitionOperation {
  require(numPartitions > 0, s"Number of partitions ($numPartitions) must be positive.")

  override def partitioning: Partitioning = {
    require(shuffle, "Partitioning can only be used in shuffle.")
    numPartitions match {
      case 1 => SinglePartition
      case _ => RoundRobinPartitioning(numPartitions)
    }
  }
  override protected def withNewChildInternal(newChild: LogicalPlan): Repartition =
    copy(child = newChild)
}

trait HasPartitionExpressions extends SQLConfHelper {

  val numPartitions = optNumPartitions.getOrElse(conf.numShufflePartitions)
  require(numPartitions > 0, s"Number of partitions ($numPartitions) must be positive.")

  def partitionExpressions: Seq[Expression]

  def optNumPartitions: Option[Int]

  def optAdvisoryPartitionSize: Option[Long]

  protected def partitioning: Partitioning = if (partitionExpressions.isEmpty) {
    RoundRobinPartitioning(numPartitions)
  } else {
    val directShuffleExprs = partitionExpressions.filter(_.isInstanceOf[DirectShufflePartitionID])
    if (directShuffleExprs.nonEmpty) {
      assert(directShuffleExprs.length == 1 && partitionExpressions.length == 1,
        s"DirectShufflePartitionID can only be used as a single partition expression, " +
          s"but found ${directShuffleExprs.length} DirectShufflePartitionID expressions " +
          s"out of ${partitionExpressions.length} total expressions")
      ShufflePartitionIdPassThrough(
        partitionExpressions.head.asInstanceOf[DirectShufflePartitionID], numPartitions)
    } else {
      val (sortOrder, nonSortOrder) = partitionExpressions.partition(_.isInstanceOf[SortOrder])
      require(sortOrder.isEmpty || nonSortOrder.isEmpty,
        s"${getClass.getSimpleName} expects that either all its `partitionExpressions` are of" +
          " type `SortOrder`, which means `RangePartitioning`, or none of them are `SortOrder`," +
          " which means `HashPartitioning`. In this case we have:" +
          s"""
             |SortOrder: $sortOrder
             |NonSortOrder: $nonSortOrder
         """.stripMargin)
      if (sortOrder.nonEmpty) {
        RangePartitioning(sortOrder.map(_.asInstanceOf[SortOrder]), numPartitions)
      } else {
        HashPartitioning(partitionExpressions, numPartitions)
      }
    }
  }
}

/**
 * This method repartitions data using [[Expression]]s into `optNumPartitions`, and receives
 * information about the number of partitions during execution. Used when a specific ordering or
 * distribution is expected by the consumer of the query result. Use [[Repartition]] for RDD-like
 * `coalesce` and `repartition`. If no `optNumPartitions` is given, by default it partitions data
 * into `numShufflePartitions` defined in `SQLConf`, and could be coalesced by AQE.
 */
case class RepartitionByExpression(
    partitionExpressions: Seq[Expression],
    child: LogicalPlan,
    optNumPartitions: Option[Int],
    optAdvisoryPartitionSize: Option[Long] = None,
    id: Long = 0)
  extends RepartitionOperation with HasPartitionExpressions with PlanReusableRepartition {

  require(optNumPartitions.isEmpty || optAdvisoryPartitionSize.isEmpty)

  override val partitioning: Partitioning = {
    if (numPartitions == 1) {
      SinglePartition
    } else {
      super.partitioning
    }
  }

  override def shuffle: Boolean = true

  // Implement PlanReusableRepartition by delegating to `id`.
  override def repartitionId: Long = id

  // PLAN_REUSE_REPARTITION lets the CTE reuse rules skip a plan with no plan-reuse repartition.
  override def nodePatternsInternal(): Seq[TreePattern] =
    if (id != 0L) Seq(PLAN_REUSE_REPARTITION) else Seq()

  override def withRepartitionId(newId: Long): RepartitionByExpression = this.copy(id = newId)

  // The plan-reuse `id` is an internal correlation field consumed by
  // ReplaceRepartitionWithCTEReuse. It is left out of the string arguments so that a repartition
  // without a plan-reuse id, which is every repartition outside a sealed CTE, renders as before,
  // and plan strings such as EXPLAIN output and golden files are unaffected by the new field. A
  // sealed CTE's plans still print its plan-reuse id, as the cteId of CTEReuseRelation and
  // CTEReuseExchange and in the LOCAL_SHUFFLE_FOR_CTE shuffle origin, so their plan strings vary
  // across runs.
  override def stringArgs: Iterator[Any] = super.stringArgs.toArray.dropRight(1).iterator

  override protected def withNewChildInternal(newChild: LogicalPlan): RepartitionByExpression =
    copy(child = newChild)
}

object RepartitionByExpression {
  def apply(
      partitionExpressions: Seq[Expression],
      child: LogicalPlan,
      numPartitions: Int): RepartitionByExpression = {
    RepartitionByExpression(partitionExpressions, child, Some(numPartitions))
  }
}

/**
 * This operator is used to rebalance the output partitions of the given `child`, so that every
 * partition is of a reasonable size (not too small and not too big). It also try its best to
 * partition the child output by `partitionExpressions`. If there are skews, Spark will split the
 * skewed partitions, to make these partitions not too big. This operator is useful when you need
 * to write the result of `child` to a table, to avoid too small/big files.
 *
 * Note that, this operator only makes sense when AQE is enabled.
 */
case class RebalancePartitions(
    partitionExpressions: Seq[Expression],
    child: LogicalPlan,
    optNumPartitions: Option[Int] = None,
    optAdvisoryPartitionSize: Option[Long] = None) extends UnaryNode with HasPartitionExpressions {

  require(optNumPartitions.isEmpty || optAdvisoryPartitionSize.isEmpty)

  override def maxRows: Option[Long] = child.maxRows
  override def output: Seq[Attribute] = child.output
  override val nodePatterns: Seq[TreePattern] = Seq(REBALANCE_PARTITIONS)

  override val partitioning: Partitioning = super.partitioning

  override protected def withNewChildInternal(newChild: LogicalPlan): RebalancePartitions =
    copy(child = newChild)
}

/**
 * A relation with one row. This is used in "SELECT ..." without a from clause.
 */
case class OneRowRelation() extends LeafNode {
  override def maxRows: Option[Long] = Some(1)
  override def output: Seq[Attribute] = Nil
  override def computeStats(): Statistics = Statistics(sizeInBytes = 1)

  /** [[org.apache.spark.sql.catalyst.trees.TreeNode.makeCopy()]] does not support 0-arg ctor. */
  override def makeCopy(newArgs: Array[AnyRef]): OneRowRelation = {
    val newCopy = OneRowRelation()
    newCopy.copyTagsFrom(this)
    newCopy
  }
}

/**
 * How the deduplication keys are specified: either an explicit set of column names
 * ([[DeduplicateKeyColumns]]) or all of the child's columns ([[DeduplicateAllColumnsAsKey]]).
 */
sealed trait DeduplicateKeySpec
case class DeduplicateKeyColumns(colNames: Seq[String]) extends DeduplicateKeySpec
case object DeduplicateAllColumnsAsKey extends DeduplicateKeySpec

/**
 * The original recipe behind a [[Deduplicate]] / [[DeduplicateWithinWatermark]] node, set by the
 * `ResolveDeduplicate` analyzer rule and retained so a streaming query can recompute its key
 * attributes at query start in the ordering pinned in the offset log (see
 * `ResolveDeduplicate.computeKeys`). A `None` spec on a node means it was not built from
 * `dropDuplicates*` (e.g. an internally/test-constructed node) and its keys must NOT be recomputed.
 *
 * @param keySpec which columns form the deduplication key.
 * @param viaSparkClassic whether this was built via Spark Classic (`Dataset.dropDuplicates*`, true)
 *   or Spark Connect (`transformDeduplicate`, false). Only consulted when recomputing the keys in
 *   the legacy order, where the two engines historically differed. See SPARK-57489.
 */
case class DeduplicateSpec(
    keySpec: DeduplicateKeySpec,
    viaSparkClassic: Boolean)

/** A logical plan for `dropDuplicates`. */
case class Deduplicate(
    keys: Seq[Attribute],
    child: LogicalPlan,
    dedupSpec: Option[DeduplicateSpec] = None) extends UnaryNode {
  // Streaming deduplication filters late rows even when event time is not part of the key.
  // A watermarked key already preserves event time; let unused alternatives be pruned.
  override def references: AttributeSet = AttributeSet(keys) ++ AttributeSet(
    if (child.isStreaming && !keys.exists(_.metadata.contains(EventTimeWatermark.delayKey))) {
      child.output.filter(_.metadata.contains(EventTimeWatermark.delayKey))
    } else {
      Seq.empty
    })
  override def maxRows: Option[Long] = child.maxRows
  override def output: Seq[Attribute] = {
    val base = child.output
    if (isStateful) WidenStatefulOpNullability.widenOutputForStatefulOp(base) else base
  }
  final override val nodePatterns: Seq[TreePattern] = Seq(DISTINCT_LIKE)
  override protected def withNewChildInternal(newChild: LogicalPlan): Deduplicate =
    copy(child = newChild)
  override def isStateful: Boolean = child.isStreaming
  // `dedupSpec` is internal metadata used only to recompute keys on streaming restart; keep it out
  // of the tree string (EXPLAIN output and golden plans).
  override protected def stringArgs: Iterator[Any] = Iterator(keys, child)
}

case class DeduplicateWithinWatermark(
    keys: Seq[Attribute],
    child: LogicalPlan,
    dedupSpec: Option[DeduplicateSpec] = None) extends UnaryNode {
  // Ensure that references include event time columns so they are not pruned away.
  override def references: AttributeSet = AttributeSet(keys) ++
    AttributeSet(child.output.filter(_.metadata.contains(EventTimeWatermark.delayKey)))
  override def maxRows: Option[Long] = child.maxRows
  override def output: Seq[Attribute] = {
    val base = child.output
    if (isStateful) WidenStatefulOpNullability.widenOutputForStatefulOp(base) else base
  }
  final override val nodePatterns: Seq[TreePattern] = Seq(DISTINCT_LIKE)
  override protected def withNewChildInternal(newChild: LogicalPlan): DeduplicateWithinWatermark =
    copy(child = newChild)
  override def isStateful: Boolean = child.isStreaming
  // `dedupSpec` is internal metadata used only to recompute keys on streaming restart; keep it out
  // of the tree string (EXPLAIN output and golden plans).
  override protected def stringArgs: Iterator[Any] = Iterator(keys, child)
}

/**
 * A trait to represent the commands that support subqueries.
 * This is used to allow such commands in the subquery-related checks.
 */
trait SupportsSubquery extends LogicalPlan

/**
 * Trait that logical plans can extend to check whether it can allow non-deterministic
 * expressions and pass the CheckAnalysis rule.
 */
trait SupportsNonDeterministicExpression extends LogicalPlan {

  /** Returns whether it allows non-deterministic expressions. */
  def allowNonDeterministicExpression: Boolean
}

/**
 * Collect arbitrary (named) metrics from a dataset. As soon as the query reaches a completion
 * point (batch query completes or streaming query epoch completes) an event is emitted on the
 * driver which can be observed by attaching a listener to the spark session. The metrics are named
 * so we can collect metrics at multiple places in a single dataset.
 *
 * This node behaves like a global aggregate. All the metrics collected must be aggregate functions
 * or be literals.
 */
case class CollectMetrics(
    name: String,
    metrics: Seq[NamedExpression],
    child: LogicalPlan,
    dataframeId: Long)
  extends UnaryNode {

  override lazy val resolved: Boolean = {
    name.nonEmpty && metrics.nonEmpty && metrics.forall(_.resolved) && childrenResolved
  }

  override def maxRows: Option[Long] = child.maxRows
  override def maxRowsPerPartition: Option[Long] = child.maxRowsPerPartition
  override def output: Seq[Attribute] = child.output

  override protected def withNewChildInternal(newChild: LogicalPlan): CollectMetrics =
    copy(child = newChild)

  override def doCanonicalize(): LogicalPlan = {
    super.doCanonicalize().asInstanceOf[CollectMetrics].copy(dataframeId = 0L)
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(COLLECT_METRICS)
}

/**
 * A placeholder for domain join that can be added when decorrelating subqueries.
 * It should be rewritten during the optimization phase.
 */
case class DomainJoin(
    domainAttrs: Seq[Attribute],
    child: LogicalPlan,
    joinType: JoinType = Inner,
    condition: Option[Expression] = None) extends UnaryNode {

  require(Seq(Inner, LeftOuter).contains(joinType), s"Unsupported domain join type $joinType")

  override def output: Seq[Attribute] = joinType match {
    case LeftOuter => domainAttrs ++ child.output.map(_.withNullability(true))
    case _ => domainAttrs ++ child.output
  }

  override def producedAttributes: AttributeSet = AttributeSet(domainAttrs)

  override protected def withNewChildInternal(newChild: LogicalPlan): DomainJoin =
    copy(child = newChild)
}

/**
 * A logical plan for lateral join.
 */
case class LateralJoin(
    left: LogicalPlan,
    right: LateralSubquery,
    joinType: JoinType,
    condition: Option[Expression]) extends UnaryNode {

  override def allAttributes: AttributeSeq = left.output ++ right.plan.output

  require(Seq(Inner, LeftOuter, Cross).contains(joinType),
    s"Unsupported lateral join type $joinType")

  override def child: LogicalPlan = left

  override def output: Seq[Attribute] = {
    joinType match {
      case LeftOuter => left.output ++ right.plan.output.map(_.withNullability(true))
      case _ => left.output ++ right.plan.output
    }
  }

  private[this] lazy val childAttributes = AttributeSeq.fromNormalOutput(
    left.output ++ right.plan.output)

  private[this] lazy val childMetadataAttributes =
    AttributeSeq(left.metadataOutput ++ right.plan.metadataOutput)

  /**
   * Optionally resolves the given strings to a [[NamedExpression]] using the input from
   * both the left plan and the lateral subquery's plan.
   */
  override def resolveChildren(
      nameParts: Seq[String],
      resolver: Resolver,
      optionalNamePartIndices: Set[Int]): Option[NamedExpression] = {
    childAttributes.resolve(nameParts, resolver, optionalNamePartIndices)
      .orElse(childMetadataAttributes.resolve(nameParts, resolver, optionalNamePartIndices))
  }

  override def childrenResolved: Boolean = left.resolved && right.resolved

  def duplicateResolved: Boolean = left.outputSet.intersect(right.plan.outputSet).isEmpty

  override lazy val resolved: Boolean = {
    childrenResolved &&
      expressions.forall(_.resolved) &&
      duplicateResolved &&
      condition.forall(_.dataType == BooleanType)
  }

  override def producedAttributes: AttributeSet = AttributeSet(right.plan.output)

  final override val nodePatterns: Seq[TreePattern] = Seq(LATERAL_JOIN)

  override protected def withNewChildInternal(newChild: LogicalPlan): LateralJoin = {
    copy(left = newChild)
  }
}


object LateralJoin {
  /**
   * A tag to identify if a Lateral Join is added by resolving table argument.
   */
  val BY_TABLE_ARGUMENT = TreeNodeTag[Unit]("by_table_argument")
}


/**
 * A logical plan for as-of join.
 * @param direction Which matching right row to keep: the last for [[Backward]], the first for
 *                  [[Forward]], or the closest key for [[Nearest]].
 * @param requiresSortMergeAsOfJoin Execution strategy selected during analysis.
 * @param orderExpression Fallback distance; sort-merge joins do not compute one.
 * @param evalContext Arithmetic settings captured when the join is constructed.
 * @param fromDataFrameUsingColumns Whether the batch path of a DataFrame join on column names
 *                                  built this join, so the [[Project]] above it returns one
 *                                  column per name. A DataFrame join on column names with a
 *                                  streaming side, or built with
 *                                  spark.sql.legacy.asOfJoin.keepBothUsingColumns, is not
 *                                  marked, and `AsOfJoin.keepBothUsingColumns` clears the mark
 *                                  of each join it restores. The canonical form leaves the mark
 *                                  out, so it is read on the analyzed plan, before a cache
 *                                  replaces any part of it.
 */
case class AsOfJoin(
    left: LogicalPlan,
    right: LogicalPlan,
    asOfCondition: Expression,
    condition: Option[Expression],
    joinType: JoinType,
    tolerance: Option[Expression],
    direction: AsOfJoinDirection,
    usingColumns: Option[Seq[String]] = None,
    matchLeftOperand: Option[Expression] = None,
    matchOperator: Option[MatchComparisonOperator] = None,
    matchRightOperand: Option[Expression] = None,
    leftSortExprs: Seq[Expression] = Nil,
    rightSortExprs: Seq[Expression] = Nil,
    requiresSortMergeAsOfJoin: Boolean = false,
    allowExactMatches: Boolean = true,
    orderExpression: Option[Expression] = None,
    evalContext: NumericEvalContext = NumericEvalContext.fromSQLConf(SQLConf.get),
    fromDataFrameUsingColumns: Boolean = false)
    extends BinaryNode {

  require(Seq(Inner, LeftOuter).contains(joinType),
    s"Unsupported as-of join type $joinType")

  override protected def stringArgs: Iterator[Any] = super.stringArgs.take(5)

  // The mark changes neither the rows nor the columns of the join, so it does not keep a SQL ASOF
  // JOIN USING and the same DataFrame join on column names from sharing a cache. Once the match
  // condition is materialized, `asOfCondition` says whether exact matches count, so the canonical
  // form leaves out `allowExactMatches` as well; a SQL join keeps it true even for `>` and `<`.
  // With the sort-merge as-of join off, the batch DataFrame join takes another execution
  // strategy, so the two still do not share one.
  override protected def doCanonicalize(): LogicalPlan = {
    val join = super.doCanonicalize().asInstanceOf[AsOfJoin]
    val materialized = join.matchLeftOperand.isEmpty && join.matchOperator.isEmpty &&
      join.matchRightOperand.isEmpty
    join.copy(
      fromDataFrameUsingColumns = false,
      allowExactMatches = materialized || join.allowExactMatches)
  }

  override def output: Seq[Attribute] =
    AsOfJoin.computeOutput(joinType, left.output, right.output)

  /** The tolerance must be a nonnegative constant. */
  def toleranceAssertion: Option[Expression] = tolerance.map { value =>
    GreaterThanOrEqual(value, Literal.default(value.dataType))
  }

  def duplicateResolved: Boolean = left.outputSet.intersect(right.outputSet).isEmpty

  override lazy val resolved: Boolean = {
    childrenResolved &&
      usingColumns.isEmpty &&
      matchLeftOperand.isEmpty &&
      matchOperator.isEmpty &&
      matchRightOperand.isEmpty &&
      (if (requiresSortMergeAsOfJoin) {
        leftSortExprs.nonEmpty && rightSortExprs.nonEmpty
      } else {
        orderExpression.nonEmpty
      }) &&
      expressions.forall(_.resolved) &&
      duplicateResolved &&
      asOfCondition.dataType == BooleanType &&
      condition.forall(_.dataType == BooleanType) &&
      toleranceAssertion.forall { assertion =>
        assertion.checkInputDataTypes().isSuccess &&
          assertion.foldable && assertion.eval().asInstanceOf[Boolean]
      }
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(AS_OF_JOIN)

  override protected def withNewChildrenInternal(
      newLeft: LogicalPlan, newRight: LogicalPlan): AsOfJoin = {
    copy(left = newLeft, right = newRight)
  }
}

object AsOfJoin extends PredicateHelper {

  /**
   * Extract equi-join key pairs and residual (non-equi) condition
   * from a conjunction. Only EqualTo is treated as equi-key;
   * EqualNullSafe is excluded because the scanner implements EqualTo
   * null semantics (left rows with any null equi-key never match and
   * are skipped or null-padded), whereas EqualNullSafe requires null
   * keys to match. Such predicates fall through to the residual
   * condition, which evaluates them per candidate pair.
   */
  def extractEquiJoinKeys(
      condition: Expression,
      left: LogicalPlan,
      right: LogicalPlan): (Seq[Expression], Seq[Expression], Option[Expression]) = {
    val leftKeys =
      new scala.collection.mutable.ArrayBuffer[Expression]()
    val rightKeys =
      new scala.collection.mutable.ArrayBuffer[Expression]()
    val residuals =
      new scala.collection.mutable.ArrayBuffer[Expression]()

    def isObjectType(e: Expression): Boolean = e match {
      case c: Cast => c.dataType.isInstanceOf[SqlObjectType]
      case _ => e.resolved && e.dataType.isInstanceOf[SqlObjectType]
    }
    splitConjunctivePredicates(condition).foreach {
      case e @ EqualTo(l, r) if isObjectType(l) || isObjectType(r) =>
        residuals += e
      case EqualTo(l, r)
          if l.references.subsetOf(left.outputSet) &&
            r.references.subsetOf(right.outputSet) =>
        leftKeys += l; rightKeys += r
      case EqualTo(l, r)
          if r.references.subsetOf(left.outputSet) &&
            l.references.subsetOf(right.outputSet) =>
        leftKeys += r; rightKeys += l
      case other =>
        residuals += other
    }
    val residual = residuals.reduceOption(And)
    (leftKeys.toSeq, rightKeys.toSeq, residual)
  }

  /**
   * Gives each DataFrame join on column names the output it had before Spark 4.4: the key column
   * of both sides. It removes the [[Project]] above the join that returns one column per name, so
   * the operators above see the whole join output. A streaming query does this when its
   * checkpoint was written with that output, so the state of its operators keeps its schema.
   * The plan keeps its own output, so a sink still gets the columns of the DataFrame. Returns why
   * instead when it cannot do this safely, and then the plan must stay as it is.
   *
   * The operators above a join get both key columns only up to the first one with its own column
   * list, such as a select, withColumn, drop, withColumnRenamed, toDF, selectExpr or a regular
   * join on column names, since that list has one column per name. A step that names a key of
   * the right side through its DataFrame, such as a filter on `quotes("sym")` or a join condition
   * with it, does not stop them: the analyzer adds that key to the Project with one column per
   * name and puts a Project above the step that drops it again, and this removes that Project
   * too when no other Project is between the step and the join. A stream-stream join above
   * the join can still store one key column: as the plan keeps its own output, the optimizer
   * prunes the key columns given back that nothing above that join reads. When one join of the
   * plan is under a union, INTERSECT, EXCEPT or CTE, no join of the plan gets both key columns
   * back. A plan without a DataFrame join on column names is returned as it is.
   */
  def keepBothUsingColumns(plan: LogicalPlan): Either[String, LogicalPlan] =
    restoreUsingJoins(plan, None)

  /**
   * Like `keepBothUsingColumns(plan)`, but gives both key columns back only to the joins that
   * give back one of `keyColumns`, as [[keyColumnsGivenBack]] finds them, and to the joins above
   * those, whose Project with one column per name would otherwise drop the columns given back
   * below it. It also gives both key columns back to a join whose hidden right key is dropped by
   * the same Project as a key of a restored join, such as the Project the analyzer puts above one
   * filter that names hidden right keys of two joins through their DataFrames, since that
   * Project is removed only when all of its joins are restored; a cache entry built from the
   * DataFrame of such a join then no longer matches it either. Every other join keeps its Project
   * with one column per name and its mark, so a cache entry of the same join still matches it.
   * The checks that keep the plan as it is still look at every join of the plan.
   */
  def keepBothUsingColumns(
      plan: LogicalPlan,
      keyColumns: AttributeSet): Either[String, LogicalPlan] =
    restoreUsingJoins(plan, Some(keyColumns))

  // TODO(SPARK-62246): when two steps name the same key of the right side through its DataFrame,
  // one above the other, such as two filters on quotes("sym"), the analyzer also adds that key to
  // the Project it put above the lower step, which then looks like a select of the user, so the
  // key stays hidden and such a query still keeps one key column.
  private def restoreUsingJoins(
      plan: LogicalPlan,
      keyColumns: Option[AttributeSet]): Either[String, LogicalPlan] = {
    // The Project only moves columns and drops keys of the right side, so every reference above
    // stays valid, and the operators above get just those keys back. It keeps a key when a
    // parent selects it.
    def isUsingProject(p: Project, join: AsOfJoin): Boolean = {
      p.projectList.forall(e => e.isInstanceOf[Attribute] && p.child.outputSet.contains(e)) &&
        droppedColumns(p).forall(rightKeys(join).contains)
    }
    // A union, INTERSECT, EXCEPT and a CTE reference match columns by position, so new columns
    // below them can move values to other columns.
    def underPositionalMatch(p: LogicalPlan, under: Boolean): Boolean = p match {
      case j: AsOfJoin if j.fromDataFrameUsingColumns && under => true
      case _ =>
        val childrenUnder = under || (p match {
          case _: Union | _: SetOperation | _: CTERelationDef => true
          case _ => false
        })
        p.children.exists(underPositionalMatch(_, childrenUnder))
    }
    val joins = markedJoins(plan)
    lazy val projects = usingProjects(plan)
    if (joins.isEmpty) {
      scala.util.Right(plan)
    } else if (underPositionalMatch(plan, under = false)) {
      scala.util.Left(
        "a join is under a union, INTERSECT, EXCEPT or CTE, which match columns by position")
    } else if (!projects.forall { case (p, j) => isUsingProject(p, j) }) {
      scala.util.Left("a Project above a join drops more than the keys of the right side")
    } else if (!joins.forall(j => projects.exists(_._2 eq j))) {
      scala.util.Left("a join has no Project with one column per name above it")
    } else {
      // Judged on the analyzed plan, before any Project is removed: a select of the user that
      // drops nothing here would drop a key column given back once the Project below it is gone.
      val oneKey = oneKeyProjects(projects)
      val hiding = keyHidingProjects(plan, oneKey)
      def isRestored(restore: Seq[AsOfJoin], j: AsOfJoin): Boolean = restore.exists(_ eq j)
      val toRestore = keyColumns match {
        case None => joins
        case Some(keys) =>
          // A join above a restored one lists the columns that the join below had with one
          // column per name, and a Project that hides keys of several joins is removed only when
          // all of them are restored, so both are restored too.
          @scala.annotation.tailrec
          def close(restore: Seq[AsOfJoin]): Seq[AsOfJoin] = {
            val more = joins.filter { j =>
              !isRestored(restore, j) && (
                restore.exists(r => j.children.exists(_.exists(_ eq r))) ||
                  hiding.exists { case (_, hidden) =>
                    hidden.exists(_ eq j) && hidden.exists(isRestored(restore, _))
                  })
            }
            if (more.isEmpty) restore else close(restore ++ more)
          }
          close(joins.filter(j => keysGivenBack(j, projects, hiding).exists(keys.contains)))
      }
      val toRemove = oneKey.collect { case (p, j) if isRestored(toRestore, j) => p } ++
        hiding.collect { case (p, hidden) if hidden.forall(isRestored(toRestore, _)) => p }
      def restore(p: LogicalPlan): LogicalPlan = p match {
        case proj: Project if toRemove.exists(_ eq proj) => restore(proj.child)
        case j: AsOfJoin if isRestored(toRestore, j) =>
          val unmarked = j.copy(
            left = restore(j.left), right = restore(j.right), fromDataFrameUsingColumns = false)
          unmarked.copyTagsFrom(j)
          unmarked
        case _ => p.withNewChildren(p.children.map(restore))
      }
      val restored = restore(plan)
      // A sink, such as foreachBatch, reads the rows with the schema of the DataFrame.
      if (!restored.resolved) {
        scala.util.Left("the plan does not resolve with both key columns")
      } else if (restored.output.map(_.exprId) == plan.output.map(_.exprId)) {
        scala.util.Right(restored)
      } else if (plan.output.forall(restored.outputSet.contains)) {
        scala.util.Right(Project(plan.output, restored))
      } else {
        scala.util.Left("the plan loses columns with both key columns")
      }
    }
  }

  /**
   * The key columns of the right side that `keepBothUsingColumns` gives back to the operators
   * above the joins of `plan`: the columns that the [[Project]] with one column per name above
   * each join drops, and the keys of the right side that it lists only because a step above
   * names them through the DataFrame of the right side, where the Project that the analyzer put
   * above that step drops them again. They keep their attributes in the plan that it returns.
   */
  def keyColumnsGivenBack(plan: LogicalPlan): AttributeSet = {
    val joins = markedJoins(plan)
    if (joins.isEmpty) {
      AttributeSet.empty
    } else {
      val projects = usingProjects(plan)
      val hiding = keyHidingProjects(plan, oneKeyProjects(projects))
      joins.map(keysGivenBack(_, projects, hiding)).foldLeft(AttributeSet.empty)(_ ++ _)
    }
  }

  // The keys of the right side of `join` that its Projects with one column per name drop, or
  // that a Project of `hiding` drops above them.
  private def keysGivenBack(
      join: AsOfJoin,
      projects: Seq[(Project, AsOfJoin)],
      hiding: Seq[(Project, Seq[AsOfJoin])]): AttributeSet = {
    val keys = rightKeys(join)
    AttributeSet(projects.collect { case (p, j) if j eq join => droppedColumns(p) }.flatten) ++
      AttributeSet(hiding.collect {
        case (p, hidden) if hidden.exists(_ eq join) =>
          p.child.output.filter(a => keys.contains(a) && !p.outputSet.contains(a))
      }.flatten)
  }

  // The keys of the right side of a join on column names.
  private def rightKeys(join: AsOfJoin): AttributeSet =
    join.condition.map(_.references.intersect(join.right.outputSet)).getOrElse(AttributeSet.empty)

  // Each Project above a DataFrame join on column names that returns one column per name, with
  // the join: the Project with one column per name, and the Projects between it and the join
  // that return all of their input but metadata columns.
  private def usingProjects(plan: LogicalPlan): Seq[(Project, AsOfJoin)] = plan.collect {
    case p @ Project(_, child) if usingJoin(child).isDefined => (p, usingJoin(child).get)
  }

  // Of `projects`, the Project with one column per name above each join: the one that no other
  // Project of the same join has below it.
  private def oneKeyProjects(projects: Seq[(Project, AsOfJoin)]): Seq[(Project, AsOfJoin)] =
    projects.filterNot { case (p, j) =>
      projects.exists { case (q, k) => (k eq j) && !(q eq p) && q.child.exists(_ eq p) }
    }

  // The Projects that the analyzer puts above a step, such as a filter or a join condition, that
  // names a hidden key of the right side of a join through the DataFrame of that side. It then
  // adds the key to the Project with one column per name of the join, and the Project above the
  // step drops it again. Such a Project lists only columns of its input and drops at least one,
  // each a key of the right side of a join whose Project with one column per name it reaches
  // through nodes that are not Projects and return every column of their input, as a filter, a
  // sort, a window or a join that keeps both sides does. Returns each with the joins whose keys
  // it drops. A select of the user lists the key, or lies between such a step and the join.
  private def keyHidingProjects(
      plan: LogicalPlan,
      oneKey: Seq[(Project, AsOfJoin)]): Seq[(Project, Seq[AsOfJoin])] = {
    def reached(p: LogicalPlan): Seq[AsOfJoin] = oneKey.find(_._1 eq p) match {
      // A join passes on the columns of a join below it.
      case Some((_, j)) => j +: j.children.flatMap(reached)
      case None => p match {
        case _: Project => Nil
        case _ if AttributeSet(p.children.flatMap(_.output)).subsetOf(p.outputSet) =>
          p.children.flatMap(reached)
        case _ => Nil
      }
    }
    plan.collect {
      case p: Project if !oneKey.exists(_._1 eq p) &&
          p.projectList.forall(e => e.isInstanceOf[Attribute] && p.child.outputSet.contains(e)) =>
        val dropped = p.child.output.filterNot(p.outputSet.contains)
        lazy val joins = reached(p.child)
        lazy val hidden = joins.filter(j => dropped.exists(rightKeys(j).contains))
        if (dropped.nonEmpty && dropped.forall(a => joins.exists(rightKeys(_).contains(a)))) {
          Some((p, hidden))
        } else {
          None
        }
    }.flatten
  }

  // The DataFrame joins on column names of `plan` that still return one column per name.
  private def markedJoins(plan: LogicalPlan): Seq[AsOfJoin] = {
    if (plan.containsPattern(AS_OF_JOIN)) {
      plan.collect { case j: AsOfJoin if j.fromDataFrameUsingColumns => j }
    } else {
      Nil
    }
  }

  // The DataFrame join on column names that returns one column per name and that `p` is, also
  // when `p` is a Project above it that returns all of its input but metadata columns. The
  // analyzer puts one between the join and the Project with one column per name when a key of
  // the join is a metadata column, and the single-pass analyzer can put one there too.
  @scala.annotation.tailrec
  private def usingJoin(p: LogicalPlan): Option[AsOfJoin] = p match {
    case j: AsOfJoin if j.fromDataFrameUsingColumns => Some(j)
    case Project(projectList, child) if projectList.forall(_.isInstanceOf[Attribute]) &&
        projectList.map(_.toAttribute).filterNot(_.isMetadataCol).map(_.exprId) ==
          child.output.filterNot(_.isMetadataCol).map(_.exprId) =>
      usingJoin(child)
    case _ => None
  }

  // The columns of its input but metadata columns that a Project drops.
  private def droppedColumns(p: Project): Seq[Attribute] =
    p.child.output.filterNot(a => a.isMetadataCol || p.outputSet.contains(a))

  /**
   * Computes the output attributes of an [[AsOfJoin]] given its join type and child outputs.
   */
  def computeOutput(
      joinType: JoinType,
      leftOutput: Seq[Attribute],
      rightOutput: Seq[Attribute]): Seq[Attribute] = joinType match {
    case LeftOuter =>
      leftOutput ++ rightOutput.map(_.withNullability(true))
    case _ =>
      leftOutput ++ rightOutput
  }

  def apply(
      left: LogicalPlan,
      right: LogicalPlan,
      leftAsOf: Expression,
      rightAsOf: Expression,
      condition: Option[Expression],
      joinType: JoinType,
      tolerance: Option[Expression],
      allowExactMatches: Boolean,
      direction: AsOfJoinDirection): AsOfJoin = {
    AsOfJoin(
      left = left,
      right = right,
      asOfCondition = Literal.TrueLiteral,
      condition = condition,
      joinType = joinType,
      tolerance = tolerance,
      direction = direction,
      matchLeftOperand = Some(leftAsOf),
      matchRightOperand = Some(rightAsOf),
      allowExactMatches = allowExactMatches
    )
  }

  /**
   * Build an [[AsOfJoin]] from a SQL `MATCH_CONDITION (left_expr op right_expr)` clause.
   * Operand normalization is deferred until analysis when join inputs are resolved. Analysis
   * then replaces the placeholder `asOfCondition` and `direction`.
   */
  def fromMatchCondition(
      left: LogicalPlan,
      right: LogicalPlan,
      leftExpr: Expression,
      operator: MatchComparisonOperator,
      rightExpr: Expression,
      condition: Option[Expression],
      joinType: JoinType,
      usingColumns: Option[Seq[String]] = None): AsOfJoin = {
    AsOfJoin(
      left,
      right,
      asOfCondition = Literal.TrueLiteral,
      condition = condition,
      joinType = joinType,
      tolerance = None,
      direction = operator.direction,
      usingColumns = usingColumns,
      matchLeftOperand = Some(leftExpr),
      matchOperator = Some(operator),
      matchRightOperand = Some(rightExpr),
      requiresSortMergeAsOfJoin = true)
  }

  /** Whether nearest matching can compare exact gaps between these key types. */
  def supportsNearestKeys(leftType: DataType, rightType: DataType): Boolean = {
    (leftType, rightType) match {
      case (_: DecimalType, _: DecimalType) => true
      case _ => leftType == rightType && (leftType match {
        case _: IntegralType | FloatType | DoubleType => true
        case DateType | _: YearMonthIntervalType | _: DayTimeIntervalType => true
        case TimestampType | TimestampNTZType | _: AnyTimestampNanoType => true
        case _ => false
      })
    }
  }

  private[catalyst] def materializeMatchComparison(
      leftOperand: Expression,
      rightOperand: Expression,
      normalizedOp: MatchComparisonOperator)
      : (Expression, Seq[Expression], Seq[Expression]) = {
    val (coercedLeft, coercedRight) = coerceMatchStringOperands(leftOperand, rightOperand)
    val asOfCondition = normalizedOp match {
      case GreaterThanOrEqualOp => GreaterThanOrEqual(coercedLeft, coercedRight)
      case GreaterThanOp => GreaterThan(coercedLeft, coercedRight)
      case LessThanOrEqualOp => LessThanOrEqual(coercedLeft, coercedRight)
      case LessThanOp => LessThan(coercedLeft, coercedRight)
    }
    val (leftSortExprs, rightSortExprs) = matchSortExpressions(coercedLeft, coercedRight)
    (asOfCondition, leftSortExprs, rightSortExprs)
  }

  /** Coerces string/non-string operands so sorting and comparison use the same value domain. */
  private[catalyst] def coerceMatchStringOperands(
      leftOperand: Expression,
      rightOperand: Expression): (Expression, Expression) = {
    val commonType = MatchConditionTypes.stringComparisonCommonType(
      leftOperand.dataType, rightOperand.dataType)
    commonType match {
      case Some(commonType) =>
        (castMatchOperand(leftOperand, commonType), castMatchOperand(rightOperand, commonType))
      case None => (leftOperand, rightOperand)
    }
  }

  /**
   * Returns right sort types with mixed NTZ leaves converted to LTZ at their own precision.
   * NTZ-to-LTZ conversion can change order across DST gaps; precision widening preserves it.
   */
  private def rightTimestampSortType(
      leftType: DataType,
      rightType: DataType): DataType = (leftType, rightType) match {
    case (left: StructType, right: StructType) if left.length == right.length =>
      StructType(left.fields.zip(right.fields).map { case (l, r) =>
        r.copy(dataType = rightTimestampSortType(l.dataType, r.dataType))
      })
    case (left: ArrayType, right: ArrayType) =>
      right.copy(elementType = rightTimestampSortType(left.elementType, right.elementType))
    case (left, TimestampNTZType) if TimestampFamily.isLtz(left) =>
      TimestampType
    case (left, right: TimestampNTZNanosType) if TimestampFamily.isLtz(left) =>
      TimestampLTZNanosType(right.precision)
    case _ => rightType
  }

  private def castMatchOperand(operand: Expression, targetType: DataType): Expression = {
    (operand, targetType) match {
      case _ if operand.dataType == targetType => operand
      case (tuple: CreateNamedStruct, struct: StructType) =>
        val values = tuple.valExprs.zip(struct.fields).map { case (value, field) =>
          castMatchOperand(value, field.dataType)
        }
        CreateNamedStruct(tuple.nameExprs.zip(values).flatMap { case (name, value) =>
          Seq(name, value)
        })
      case _ => Cast(operand, targetType)
    }
  }

  /**
   * Shared MATCH_CONDITION operand type rules used by analysis validation and by expression
   * materialization so the two paths cannot drift.
   */
  private[catalyst] object MatchConditionTypes {

    def isValidOperandType(dataType: DataType): Boolean = RowOrdering.isOrderable(dataType)

    /** Whether the `>=` this join builds can compare the two operands. */
    def areOperandsCompatible(leftType: DataType, rightType: DataType): Boolean = {
      if (!isValidOperandType(leftType) || !isValidOperandType(rightType)) {
        false
      } else if (isCompositeOperand(leftType, rightType)) {
        areFieldTypesCompatible(leftType, rightType)
      } else if (isExactlyOneStringPair(leftType, rightType)) {
        stringComparisonCommonType(leftType, rightType).isDefined
      } else {
        TypeCoercion.findWiderTypeForTwo(leftType, rightType).isDefined
      }
    }

    /** True when either operand is a STRUCT or ARRAY. */
    private def isCompositeOperand(
        leftType: DataType,
        rightType: DataType): Boolean =
      Seq(leftType, rightType).exists(t => t.isInstanceOf[StructType] || t.isInstanceOf[ArrayType])

    /** True when exactly one operand is a string. */
    private def isExactlyOneStringPair(leftType: DataType, rightType: DataType): Boolean =
      leftType.isInstanceOf[StringType] != rightType.isInstanceOf[StringType]

    /** Common type of a string vs non-string scalar pair, mirroring the comparison's coercion. */
    private[catalyst] def stringComparisonCommonType(
        leftType: DataType,
        rightType: DataType): Option[DataType] = {
      if (!isExactlyOneStringPair(leftType, rightType)) {
        None
      } else {
        val commonType = if (SQLConf.get.ansiEnabled) {
          AnsiStringPromotionTypeCoercion.findWiderTypeForString(leftType, rightType)
        } else {
          TypeCoercion.findCommonTypeForBinaryComparison(leftType, rightType, SQLConf.get)
        }
        commonType.filter(isValidOperandType)
      }
    }

    /** STRUCT/ARRAY operands: fields and elements coerce only as the `>=` comparison can. */
    private def areFieldTypesCompatible(leftType: DataType, rightType: DataType): Boolean =
      (leftType, rightType) match {
        case (ArrayType(_, _), ArrayType(_, _)) => areArrayElementsCompatible(leftType, rightType)
        case (_: StructType, _: StructType) => comparisonCommonType(leftType, rightType).isDefined
        case _ => false
      }

    /** Whether array elements have the common type required by their comparison. */
    def areArrayElementsCompatible(leftType: DataType, rightType: DataType): Boolean =
      (leftType, rightType) match {
        case (ArrayType(leftElem, _), ArrayType(rightElem, _)) =>
          comparisonCommonType(leftElem, rightElem).isDefined
        case _ => false
      }

    /**
     * Type the `>=` uses for two orderable operands: already structurally equal (names and
     * nullability ignored), or a tightest common type; no string/decimal promotion.
     */
    def comparisonCommonType(left: DataType, right: DataType): Option[DataType] = {
      if (!isValidOperandType(left) || !isValidOperandType(right)) {
        None
      } else if (DataType.equalsStructurally(left, right, ignoreNullability = true)) {
        Some(left)
      } else {
        tightestCommonType(left, right)
      }
    }

    /** Tightest common type (ANSI-aware), the only widening a comparison does. */
    def tightestCommonType(left: DataType, right: DataType): Option[DataType] = {
      val coercion = if (SQLConf.get.ansiEnabled) AnsiTypeCoercion else TypeCoercion
      coercion.findTightestCommonType(left, right)
    }
  }

  /**
   * Sort-merge ASOF join sorts each side by these expressions (after equi-keys) so the
   * right-side buffer is ordered consistently with the MATCH_CONDITION comparison.
   *
   * Each side picks its own keys, because the two sides are never compared key by key. A SQL
   * tuple `(t.a, t.b)` sorts by its parts. A tuple is never NULL, so this keeps the comparison
   * order. Anything else sorts as one value, so a NULL struct comes before a struct of NULL
   * fields, the same as in the comparison.
   * Array operands sort element-wise; length mismatches follow Spark array ordering semantics.
   */
  def matchSortExpressions(
      leftOperand: Expression,
      rightOperand: Expression): (Seq[Expression], Seq[Expression]) = {
    val timeZone = DateTimeUtils.getZoneId(SQLConf.get.sessionLocalTimeZone)
    val rightTarget = if (timeZone.getRules.isFixedOffset) {
      // A fixed offset preserves the order of NTZ values, including inside composite keys.
      rightOperand.dataType
    } else {
      rightTimestampSortType(leftOperand.dataType, rightOperand.dataType)
    }
    // The scan searches the right buffer independently for each left row.
    (matchSortKeys(leftOperand), matchSortKeys(castMatchOperand(rightOperand, rightTarget)))
  }

  /** A SQL tuple becomes [[CreateNamedStruct]] and sorts by its parts. */
  private def matchSortKeys(operand: Expression): Seq[Expression] = operand match {
    case tuple: CreateNamedStruct if tuple.valExprs.nonEmpty => tuple.valExprs
    case other => Seq(other)
  }

  private[catalyst] def normalizeMatchOperands(
      leftSet: AttributeSet,
      rightSet: AttributeSet,
      expr1: Expression,
      operator: MatchComparisonOperator,
      expr2: Expression,
      isDataFrame: Boolean = false): (Expression, Expression, MatchComparisonOperator) = {
    val expr1Side = operandJoinSide(expr1, leftSet, rightSet)
    val expr2Side = operandJoinSide(expr2, leftSet, rightSet)
    (expr1Side, expr2Side) match {
      case (Some(true), Some(false)) => (expr1, expr2, operator)
      case (Some(false), Some(true)) => (expr2, expr1, operator.flip)
      case _ if isDataFrame =>
        throw QueryCompilationErrors.asOfJoinKeyReferenceError(expr1, expr2)
      case _ =>
        throw QueryCompilationErrors.asOfJoinMatchConditionTableReferenceError(expr1, expr2)
    }
  }

  private def operandJoinSide(
      expr: Expression,
      leftSet: AttributeSet,
      rightSet: AttributeSet): Option[Boolean] = {
    val refs = expr.references
    if (refs.isEmpty) {
      // Constant operand (literal, current_timestamp(), session variable): no join input.
      None
    } else if (refs.subsetOf(leftSet)) {
      Some(true)
    } else if (refs.subsetOf(rightSet)) {
      Some(false)
    } else {
      None
    }
  }

  /** Builds the subtraction-based distance for a DataFrame fallback join. */
  private[catalyst] def makeOrderingExpr(
      leftAsOf: Expression,
      rightAsOf: Expression,
      direction: AsOfJoinDirection,
      evalContext: NumericEvalContext): Expression = {
    def subtract(left: Expression, right: Expression): Expression = {
      Subtract(left = left, right = right, evalContext = evalContext)
    }

    direction match {
      case Backward => subtract(leftAsOf, rightAsOf)
      case Forward => subtract(rightAsOf, leftAsOf)
      case Nearest =>
        If(GreaterThan(leftAsOf, rightAsOf),
          subtract(leftAsOf, rightAsOf), subtract(rightAsOf, leftAsOf))
    }
  }

  private[catalyst] def makeAsOfCond(
      leftAsOf: Expression,
      rightAsOf: Expression,
      tolerance: Option[Expression],
      allowExactMatches: Boolean,
      direction: AsOfJoinDirection,
      evalContext: NumericEvalContext): Expression = {
    val base = (allowExactMatches, direction) match {
      case (true, Backward) => GreaterThanOrEqual(leftAsOf, rightAsOf)
      case (false, Backward) => GreaterThan(leftAsOf, rightAsOf)
      case (true, Forward) => LessThanOrEqual(leftAsOf, rightAsOf)
      case (false, Forward) => LessThan(leftAsOf, rightAsOf)
      case (true, Nearest) => Literal.TrueLiteral
      case (false, Nearest) => Not(EqualTo(leftAsOf, rightAsOf))
    }
    tolerance match {
      case Some(tolerance) =>
        val lowerBound = Subtract(left = leftAsOf, right = tolerance, evalContext = evalContext)
        val upperBound = Add(left = leftAsOf, right = tolerance, evalContext = evalContext)
        (allowExactMatches, direction) match {
          case (true, Backward) =>
            And(base, GreaterThanOrEqual(rightAsOf, lowerBound))
          case (false, Backward) =>
            And(base, GreaterThanOrEqual(rightAsOf, lowerBound))
          case (true, Forward) =>
            And(base, LessThanOrEqual(rightAsOf, upperBound))
          case (false, Forward) =>
            And(base, LessThanOrEqual(rightAsOf, upperBound))
          case (true, Nearest) =>
            And(GreaterThanOrEqual(rightAsOf, lowerBound),
              LessThanOrEqual(rightAsOf, upperBound))
          case (false, Nearest) =>
            And(base,
              And(GreaterThanOrEqual(rightAsOf, lowerBound),
                LessThanOrEqual(rightAsOf, upperBound)))
        }
      case None => base
    }
  }
}
