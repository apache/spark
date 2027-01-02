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

import org.apache.spark.SparkException
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{DeduplicateKeySpec, Filter, LeafNode, LogicalPlan, SupportsSubquery, UnaryNode}
import org.apache.spark.sql.catalyst.plans.physical.HashPartitioning
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.catalyst.util.TypeUtils.{toSQLId, toSQLType}
import org.apache.spark.sql.connector.catalog.TableWritePrivilege
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.types.{DataType, FileType, Metadata, SqlObjectType, StructLike, StructType}
import org.apache.spark.sql.util.{CaseInsensitiveStringMap, SchemaUtils}
import org.apache.spark.unsafe.types.CalendarInterval
import org.apache.spark.util.ArrayImplicits._

/**
 * Thrown when an invalid attempt is made to access a property of a tree that has yet to be fully
 * resolved.
 */
class UnresolvedException(function: String)
  extends SparkException(
    errorClass = "INTERNAL_ERROR",
    messageParameters = Map("message" -> s"Invalid call to $function on unresolved object"),
    cause = null)

/** Parent trait for unresolved node types */
trait UnresolvedNode extends LogicalPlan {
  override def output: Seq[Attribute] = Nil
  override lazy val resolved: Boolean = false
}

/** Parent trait for unresolved leaf node types */
trait UnresolvedLeafNode extends LeafNode with UnresolvedNode

/** Parent trait for unresolved unary node types */
trait UnresolvedUnaryNode extends UnaryNode with UnresolvedNode

/**
 * A logical plan placeholder that holds the identifier clause string expression. It will be
 * replaced by the actual logical plan with the evaluated identifier string.
 *
 * Extends `NamedRelation` so it can occupy a `NamedRelation`-typed slot (e.g.
 * `OverwriteByExpression.table`) directly at parse time, instead of wrapping the whole command.
 *
 * Depending on the command shape, the parser uses this node either as the plan root or within the
 * command's identifier slot. For INSERT, the slot is a child of `UnresolvedInsert` until the
 * identifier expression has been evaluated.
 */
case class PlanWithUnresolvedIdentifier(
    identifierExpr: Expression,
    children: Seq[LogicalPlan],
    planBuilder: (Seq[String], Seq[LogicalPlan]) => LogicalPlan)
  extends UnresolvedNode with NamedRelation {

  def this(identifierExpr: Expression, planBuilder: Seq[String] => LogicalPlan) = {
    this(identifierExpr, Nil, (ident, _) => planBuilder(ident))
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(PLAN_WITH_UNRESOLVED_IDENTIFIER)

  // Placeholder name used by error paths that render `NamedRelation.name` for an unresolved
  // table reference -- e.g. `SparkStrategies.extractTableNameForError` and the `r: NamedRelation`
  // fallback in `QueryCompilationErrors`. Renders as the SQL text of the identifier expression
  // (e.g. `IDENTIFIER(:p)` or `concat('a', 'b')`) so error messages remain informative.
  override def name: String = identifierExpr.sql

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[LogicalPlan]): LogicalPlan =
    copy(identifierExpr, newChildren, planBuilder)
}

/**
 * An expression placeholder that holds the identifier clause string expression. It will be
 * replaced by the actual expression with the evaluated identifier string.
 *
 * Note, the `exprBuilder` is a lambda and may hide other expressions from the expression tree. To
 * avoid it, this placeholder has a field to hold other expressions, so that they can be properly
 * transformed by catalyst rules.
 */
case class ExpressionWithUnresolvedIdentifier(
    identifierExpr: Expression,
    otherExprs: Seq[Expression],
    exprBuilder: (Seq[String], Seq[Expression]) => Expression)
  extends Expression with Unevaluable {

  def this(identifierExpr: Expression, exprBuilder: Seq[String] => Expression) = {
    this(identifierExpr, Nil, (ident, _) => exprBuilder(ident))
  }

  override lazy val resolved = false
  override def children: Seq[Expression] = identifierExpr +: otherExprs
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_IDENTIFIER)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): Expression = {
    copy(identifierExpr = newChildren.head, otherExprs = newChildren.drop(1))
  }
}

/**
 * Holds the raw table identifier and lookup context for an unresolved INSERT target.
 *
 * This is deliberately not a [[NamedRelation]]: while it is a child of
 * [[org.apache.spark.sql.catalyst.plans.logical.UnresolvedInsert]], it must not be interpreted as
 * a readable relation or substituted with a same-named CTE. It is converted to an
 * [[UnresolvedRelation]] when the enclosing INSERT is lowered to `InsertIntoStatement`.
 */
case class UnresolvedInsertTarget(
    multipartIdentifier: Seq[String],
    options: CaseInsensitiveStringMap,
    writePrivileges: Set[TableWritePrivilege]) extends UnresolvedLeafNode {

  /** Converts this target to an [[UnresolvedRelation]] that keeps its origin and tags. */
  def toUnresolvedRelation: UnresolvedRelation = {
    val relation = CurrentOrigin.withOrigin(origin) {
      UnresolvedRelation(multipartIdentifier, options).requireWritePrivileges(writePrivileges)
    }
    relation.copyTagsFrom(this)
    relation
  }
}

/**
 * Holds the name of a relation that has yet to be looked up in a catalog.
 *
 * @param multipartIdentifier table name, the location of files or Kafka topic name, etc.
 * @param options options to scan this relation.
 */
case class UnresolvedRelation(
    multipartIdentifier: Seq[String],
    options: CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty(),
    override val isStreaming: Boolean = false)
  extends UnresolvedLeafNode with NamedRelation {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  /** Returns a `.` separated name for this relation. */
  def tableName: String = multipartIdentifier.quoted

  override def name: String = tableName

  /** Whether this relation is the target of a write, i.e. it requires write privileges. */
  def isWriteTarget: Boolean = options.containsKey(UnresolvedRelation.REQUIRED_WRITE_PRIVILEGES)

  def requireWritePrivileges(privileges: Set[TableWritePrivilege]): UnresolvedRelation = {
    if (privileges.nonEmpty) {
      val newOptions = new java.util.HashMap[String, String]
      // CaseInsensitiveStringMap's Map view exposes lowercase keys. Copy the original map to
      // preserve user-provided key casing when adding the internal marker.
      newOptions.putAll(options.asCaseSensitiveMap())
      newOptions.put(UnresolvedRelation.REQUIRED_WRITE_PRIVILEGES, privileges.mkString(","))
      copy(options = new CaseInsensitiveStringMap(newOptions))
    } else {
      this
    }
  }

  def clearWritePrivileges: UnresolvedRelation = {
    if (options.containsKey(UnresolvedRelation.REQUIRED_WRITE_PRIVILEGES)) {
      val newOptions = new java.util.HashMap[String, String]
      // Preserve user-provided key casing while removing the internal marker as well.
      newOptions.putAll(options.asCaseSensitiveMap())
      newOptions.remove(UnresolvedRelation.REQUIRED_WRITE_PRIVILEGES)
      copy(options = new CaseInsensitiveStringMap(newOptions))
    } else {
      this
    }
  }

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_RELATION)
}

object UnresolvedRelation {
  // An internal option of `UnresolvedRelation` to specify the required write privileges when
  // writing data to this relation.
  val REQUIRED_WRITE_PRIVILEGES = "__required_write_privileges__"

  def apply(
      tableIdentifier: TableIdentifier,
      extraOptions: CaseInsensitiveStringMap,
      isStreaming: Boolean): UnresolvedRelation = {
    UnresolvedRelation(tableIdentifier.nameParts, extraOptions, isStreaming)
  }

  def apply(tableIdentifier: TableIdentifier): UnresolvedRelation =
    UnresolvedRelation(tableIdentifier.nameParts)
}

/**
 * An inline table that has not been resolved yet. Once resolved, it is turned by the analyzer into
 * a [[org.apache.spark.sql.catalyst.plans.logical.LocalRelation]], or into an
 * [[org.apache.spark.sql.catalyst.plans.logical.Expand]] over a
 * [[org.apache.spark.sql.catalyst.plans.logical.OneRowRelation]] if some of its expressions are
 * evaluated when the query runs.
 *
 * @param names list of column names
 * @param rows expressions for the data
 */
case class UnresolvedInlineTable(
    names: Seq[String],
    rows: Seq[Seq[Expression]])
  extends UnresolvedLeafNode {

  final override val nodePatterns: Seq[TreePattern] = Seq(INLINE_TABLE_EVAL)

  lazy val expressionsResolved: Boolean = rows.forall(_.forall(_.resolved))
}

/**
 * An resolved inline table that holds all the expressions that were checked for
 * the right shape and common data types.
 * This is a preparation step for [[org.apache.spark.sql.catalyst.optimizer.EvalInlineTables]] which
 * will produce a [[org.apache.spark.sql.catalyst.plans.logical.LocalRelation]]
 * for this inline table.
 *
 * @param output list of column attributes
 * @param rows expressions for the data rows
 */
case class ResolvedInlineTable(rows: Seq[Seq[Expression]], output: Seq[Attribute])
  extends LeafNode {
  final override val nodePatterns: Seq[TreePattern] = Seq(INLINE_TABLE_EVAL)
}

/**
 * A table-valued function, e.g.
 * {{{
 *   select id from range(10);
 * }}}
 *
 * @param name user-specified name of this table-value function
 * @param functionArgs list of function arguments
 */
case class UnresolvedTableValuedFunction(
    name: Seq[String],
    functionArgs: Seq[Expression],
    override val isStreaming: Boolean = false)
  extends UnresolvedLeafNode {

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_TABLE_VALUED_FUNCTION)
}

object UnresolvedTableValuedFunction {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  def apply(
      name: String,
      functionArgs: Seq[Expression]): UnresolvedTableValuedFunction = {
    UnresolvedTableValuedFunction(Seq(name), functionArgs)
  }

  def apply(
      name: FunctionIdentifier,
      functionArgs: Seq[Expression]): UnresolvedTableValuedFunction = {
    UnresolvedTableValuedFunction(name.asMultipart, functionArgs)
  }
}

/**
 * A table-valued function with output column aliases, e.g.
 * {{{
 *   // Assign alias names
 *   select t.a from range(10) t(a);
 * }}}
 *
 * @param name user-specified name of the table-valued function
 * @param child logical plan of the table-valued function
 * @param outputNames alias names of function output columns. The analyzer adds [[Project]]
 *                    to rename the output columns.
 */
case class UnresolvedTVFAliases(
    name: Seq[String],
    child: LogicalPlan,
    outputNames: Seq[String]) extends UnresolvedUnaryNode {

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_TVF_ALIASES)

  override protected def withNewChildInternal(newChild: LogicalPlan): LogicalPlan =
    copy(child = newChild)
}

object UnresolvedTVFAliases {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  def apply(
      name: String,
      child: LogicalPlan,
      outputNames: Seq[String]): UnresolvedTVFAliases = {
    UnresolvedTVFAliases(Seq(name), child, outputNames)
  }

  def apply(
      name: FunctionIdentifier,
      child: LogicalPlan,
      outputNames: Seq[String]): UnresolvedTVFAliases = {
    UnresolvedTVFAliases(name.asMultipart, child, outputNames)
  }
}

/**
 * Holds the name of an attribute that has yet to be resolved.
 */
case class UnresolvedAttribute(nameParts: Seq[String]) extends Attribute with Unevaluable {

  def name: String =
    nameParts.map(n => if (n.contains(".")) s"`$n`" else n).mkString(".")

  override def exprId: ExprId = throw new UnresolvedException("exprId")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def qualifier: Seq[String] = throw new UnresolvedException("qualifier")
  override lazy val resolved = false

  override def newInstance(): UnresolvedAttribute = this
  override def withNullability(newNullability: Boolean): UnresolvedAttribute = this
  override def withQualifier(newQualifier: Seq[String]): UnresolvedAttribute = this
  override def withName(newName: String): UnresolvedAttribute = UnresolvedAttribute.quoted(newName)
  override def withMetadata(newMetadata: Metadata): Attribute = this
  override def withExprId(newExprId: ExprId): UnresolvedAttribute = this
  override def withDataType(newType: DataType): Attribute = this
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_ATTRIBUTE)

  override def toString: String = s"'$name"

  override def sql: String = nameParts.map(quoteIfNeeded(_)).mkString(".")

  /**
   * Returns true if this matches the token. This requires the attribute to only have one part in
   * its name and that matches the given token in a case insensitive way.
   */
  def equalsIgnoreCase(token: String): Boolean = {
    nameParts.length == 1 && nameParts.head.equalsIgnoreCase(token)
  }
}

object UnresolvedAttribute extends AttributeNameParser {
  /**
   * Creates an [[UnresolvedAttribute]], parsing segments separated by dots ('.').
   */
  def apply(name: String): UnresolvedAttribute =
    new UnresolvedAttribute(CatalystSqlParser.parseMultipartIdentifier(name))

  /**
   * Creates an [[UnresolvedAttribute]], from a single quoted string (for example using backticks in
   * HiveQL.  Since the string is consider quoted, no processing is done on the name.
   */
  def quoted(name: String): UnresolvedAttribute = new UnresolvedAttribute(Seq(name))

  /**
   * Creates an [[UnresolvedAttribute]] from a string in an embedded language.  In this case
   * we treat it as a quoted identifier, except for '.', which must be further quoted using
   * backticks if it is part of a column name.
   */
  def quotedString(name: String): UnresolvedAttribute =
    new UnresolvedAttribute(parseAttributeName(name))
}

/**
 * Represents an unresolved generator, which will be created by the parser for
 * the [[org.apache.spark.sql.catalyst.plans.logical.Generate]] operator.
 * The analyzer will resolve this generator.
 */
case class UnresolvedGenerator(name: FunctionIdentifier, children: Seq[Expression])
  extends Generator {

  override def elementSchema: StructType = throw new UnresolvedException("elementTypes")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def foldable: Boolean = throw new UnresolvedException("foldable")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override lazy val resolved = false

  override def prettyName: String = name.unquotedString
  override def toString: String = s"'$name(${children.mkString(", ")})"

  override def eval(input: InternalRow = null): IterableOnce[InternalRow] =
    throw QueryExecutionErrors.cannotEvaluateExpressionError(this)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    throw QueryExecutionErrors.cannotGenerateCodeForExpressionError(this)

  override def terminate(): IterableOnce[InternalRow] =
    throw QueryExecutionErrors.cannotTerminateGeneratorError(this)

  override protected def withNewChildrenInternal(
    newChildren: IndexedSeq[Expression]): UnresolvedGenerator = copy(children = newChildren)
}

/**
 * Represents an unresolved function that is being invoked. The analyzer will resolve the function
 * arguments first, then look up the function by name and arguments, and return an expression that
 * can be evaluated to get the result of this function invocation.
 *
 * `boundOwner`, when set, is the SQL PATH candidate that direct-star preprocessing selected as this
 * call's owner (a relative persistent-catalog candidate stays relative until later resolution
 * qualifies it); later resolution binds to exactly it instead of re-walking the SQL PATH
 * (see [[FunctionResolution.selectRoutedSqlJsonDirectStarOwner]]).
 *
 * `isOrderingInArguments` is true if `orderingWithinGroup` comes from an ORDER BY in the argument
 * list, as in `array_agg(x ORDER BY y)`, instead of from WITHIN GROUP (ORDER BY ...).
 */
case class UnresolvedFunction(
    nameParts: Seq[String],
    arguments: Seq[Expression],
    isDistinct: Boolean,
    filter: Option[Expression] = None,
    ignoreNulls: Option[Boolean] = None,
    orderingWithinGroup: Seq[SortOrder] = Seq.empty,
    isInternal: Boolean = false,
    boundOwner: Option[Seq[String]] = None,
    isOrderingInArguments: Boolean = false)
  extends Expression with Unevaluable {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  override def children: Seq[Expression] = arguments ++ filter.toSeq ++ orderingWithinGroup

  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override lazy val resolved = false
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_FUNCTION)

  override def prettyName: String = nameParts.quoted
  override def toString: String = {
    val distinct = if (isDistinct) "distinct " else ""
    s"'${nameParts.quoted}($distinct${children.mkString(", ")})"
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): UnresolvedFunction = {
    if (filter.isDefined) {
      if (orderingWithinGroup.isEmpty) {
        copy(arguments = newChildren.dropRight(1), filter = Some(newChildren.last))
      } else {
        val nonArgs = newChildren.takeRight(orderingWithinGroup.length + 1)
        val newSortOrders = nonArgs.tail.asInstanceOf[Seq[SortOrder]]
        val newFilter = Some(nonArgs.head)
        val newArgs = newChildren.dropRight(orderingWithinGroup.length + 1)
        copy(arguments = newArgs, filter = newFilter, orderingWithinGroup = newSortOrders)
      }
    } else if (orderingWithinGroup.isEmpty) {
      copy(arguments = newChildren)
    } else {
      val newSortOrders =
        newChildren.takeRight(orderingWithinGroup.length).asInstanceOf[Seq[SortOrder]]
      val newArgs = newChildren.dropRight(orderingWithinGroup.length)
      copy(arguments = newArgs, orderingWithinGroup = newSortOrders)
    }
  }
}

object UnresolvedFunction {
  import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._

  def apply(
      name: FunctionIdentifier,
      arguments: Seq[Expression],
      isDistinct: Boolean): UnresolvedFunction = {
    UnresolvedFunction(name.asMultipart, arguments, isDistinct)
  }

  def apply(name: String, arguments: Seq[Expression], isDistinct: Boolean): UnresolvedFunction = {
    UnresolvedFunction(Seq(name), arguments, isDistinct)
  }
}

/**
 * Encapsulates the arguments needed for [[Star.expandStar]].
 *
 * @param childOperatorOutput The output attributes of the child operator
 * @param childOperatorMetadataOutput The metadata output attributes of the child operator
 * @param resolve A function to resolve the given name parts to an attribute
 * @param suggestedAttributes A list of attributes that are suggested for expansion
 * @param resolver The resolver used to match the name parts
 * @param cleanupNestedAliasesDuringStructExpansion Whether to cleanup nested aliases during
 *                                                  struct expansion
 */
case class ExpandStarParameters(
    childOperatorOutput: Seq[Attribute],
    childOperatorMetadataOutput: Seq[Attribute],
    resolve: (Seq[String], Resolver) => Option[NamedExpression],
    suggestedAttributes: Seq[Attribute],
    resolver: Resolver,
    cleanupNestedAliasesDuringStructExpansion: Boolean = false
)

/**
 * Represents all of the input attributes to a given relational operator, for example in
 * "SELECT * FROM ...". A [[Star]] gets automatically expanded during analysis.
 */
trait Star extends NamedExpression {

  override def name: String = throw new UnresolvedException("name")
  override def exprId: ExprId = throw new UnresolvedException("exprId")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def qualifier: Seq[String] = throw new UnresolvedException("qualifier")
  override def toAttribute: Attribute = throw new UnresolvedException("toAttribute")
  override def newInstance(): NamedExpression = throw new UnresolvedException("newInstance")
  override lazy val resolved = false

  /**
   *
   * Expand the * as either:
   *  1. all the columns in the output of the input logical plan
   *  2. struct expansion - returning the fields of the target struct as top-level columns
   *     e.g. SELECT x.* => fields of struct x
   *
   * It uses output and metadata output attributes of the child
   * for the expansion, and it supports both recursive and non-recursive data types.
   *
   * @param parameters The arguments needed for star expansion
   */
  def expandStar(parameters: ExpandStarParameters): Seq[NamedExpression]

  /**
   * Entry point for fixed point analyzer.
   */
  final def expand(input: LogicalPlan, resolver: Resolver): Seq[NamedExpression] = {
    expandStar(
      ExpandStarParameters(
        childOperatorOutput = input.output,
        childOperatorMetadataOutput = input.metadataOutput,
        resolve = input.resolve,
        suggestedAttributes = input.inputSet.toSeq,
        resolver = resolver
      )
    )
  }
}

/**
 * Represents all of the input attributes to a given relational operator, for example in
 * "SELECT * FROM ...".
 * "SELECT * FROM ..." or "SELECT * EXCEPT(...) FROM ..."
 *
 * This is also used to expand structs. For example:
 * "SELECT record.* from (SELECT struct(a,b,c) as record ...)
 *
 * This trait provides the shared behavior among the classes for SELECT * ([[UnresolvedStar]])
 * and SELECT * EXCEPT ([[UnresolvedStarExceptOrReplace]]), etc. [[UnresolvedStar]] is just a case
 * class of this, while [[UnresolvedStarExceptOrReplace]] or other classes add some additional logic
 * to the expand method.
 */
trait UnresolvedStarBase extends Star with Unevaluable {

  /**
   * An optional name that should be the target of the expansion. If omitted all
   * targets' columns are produced. This can either be a table name or struct name. This
   * is a list of identifiers that is the path of the expansion.
   */
  def target: Option[Seq[String]]

  /**
   * Returns true if the nameParts is a subset of the last elements of qualifier of the attribute.
   *
   * For example, the following should all return true:
   *   - `SELECT ns1.ns2.t.* FROM ns1.ns2.t` where nameParts is Seq("ns1", "ns2", "t") and
   *     qualifier is Seq("ns1", "ns2", "t").
   *   - `SELECT ns2.t.* FROM ns1.ns2.t` where nameParts is Seq("ns2", "t") and
   *     qualifier is Seq("ns1", "ns2", "t").
   *   - `SELECT t.* FROM ns1.ns2.t` where nameParts is Seq("t") and
   *     qualifier is Seq("ns1", "ns2", "t").
   */
  protected def matchedQualifier(
      attribute: Attribute,
      nameParts: Seq[String],
      resolver: Resolver): Boolean = {
    val qualifierList = if (nameParts.length == attribute.qualifier.length) {
      attribute.qualifier
    } else {
      attribute.qualifier.takeRight(nameParts.length)
    }
    nameParts.corresponds(qualifierList)(resolver)
  }

  def isQualifiedByTable(childOperatorOutput: Seq[Attribute], resolver: Resolver): Boolean = {
    target.exists(nameParts => childOperatorOutput.exists(matchedQualifier(_, nameParts, resolver)))
  }

  override def expandStar(parameters: ExpandStarParameters): Seq[NamedExpression] = {
    // If there is no table specified, use all non-hidden input attributes.
    if (target.isEmpty) return parameters.childOperatorOutput

    // If there is a table specified, use hidden input attributes as well
    val hiddenOutput = parameters.childOperatorMetadataOutput
      .filter(_.qualifiedAccessOnly)
      // Remove the qualified-access-only restriction immediately. The expanded attributes will be
      // put in a logical plan node and becomes normal attributes. They can still keep the special
      // attribute metadata to indicate that they are from metadata columns, but they should not
      // keep any restrictions that may break column resolution for normal attributes.
      // See SPARK-42084 for more details.
      .map(_.markAsAllowAnyAccess())
    val expandedAttributes = (hiddenOutput ++ parameters.childOperatorOutput)
      .filter(matchedQualifier(_, target.get, parameters.resolver))

    if (expandedAttributes.nonEmpty) return expandedAttributes

    // Try to resolve it as a struct expansion. If there is a conflict and both are possible,
    // (i.e. [name].* is both a table and a struct), the struct path can always be qualified.
    val attribute = parameters.resolve(target.get, parameters.resolver)
    if (attribute.isDefined) {
      // If cleanupNestedAliasesDuringStructExpansion is true, we remove nested aliases during
      // struct expansion. This is something which is done in the CleanupAliases rule but for the
      // single-pass analyzer it has to be done here to avoid additional tree traversals.
      val normalizedAttribute = if (parameters.cleanupNestedAliasesDuringStructExpansion) {
        attribute.get match {
          case a: Alias => a.child
          case other => other
        }
      } else {
        attribute.get
      }
      // This target resolved to an attribute in child. It must be a struct or an OBJECT. Expand it.
      normalizedAttribute.dataType match {
        case StructLike(fields) => fields.toImmutableArraySeq.zipWithIndex.map {
          case (f, i) =>
            val extract = GetStructField(normalizedAttribute, i)
            Alias(extract, f.name)()
        }

        case other =>
          throw QueryCompilationErrors.starExpandDataTypeNotSupportedError(target.get, other)
      }
    } else {
      val from = parameters.suggestedAttributes.map(_.name).map(toSQLId).mkString(", ")
      val targetString = target.get.mkString(".")
      throw QueryCompilationErrors.cannotResolveStarExpandGivenInputColumnsError(
        targetString, from)
    }
  }

  override def toString: String = target.map(_.mkString("", ".", ".")).getOrElse("") + "*"
}

/**
 * Represents some of the input attributes to a given relational operator, for example in
 * "SELECT * EXCEPT(a) FROM ...".
 *
 * @param target an optional name that should be the target of the expansion. If omitted all
 *              targets' columns are produced. This can only be a table name. This
 *              is a list of identifiers that is the path of the expansion.
 *
 * @param excepts a list of names that should be excluded from the expansion.
 *
 * @param replacements an optional list of expressions that should be used to replace the
 *                     expressions removed by EXCEPT. If present, the length of this list must
 *                     be the same as the length of the EXCEPT list. This supports replacing
 *                     expressions instead of excluding them from the original SELECT list.
 *                     With replacements, each EXCEPT name must resolve to a top-level column.
 *
 * @param appendMissingReplacements if true, an EXCEPT name that matches no expanded column is not
 *                                  an error: its replacement is appended after the expanded
 *                                  columns instead. Requires `replacements`.
 */
case class UnresolvedStarExceptOrReplace(
    target: Option[Seq[String]],
    excepts: Seq[Seq[String]],
    replacements: Option[Seq[NamedExpression]],
    appendMissingReplacements: Boolean = false)
  extends LeafExpression with UnresolvedStarBase {

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_STAR_EXCEPT_OR_REPLACE)

  /**
   * We expand the * EXCEPT by the following three steps:
   * 1. use the original .expandStar() to get top-level column list or struct expansion
   * 2. resolve excepts (with respect to the Seq[NamedExpression] returned from (1))
   * 3. filter the expanded columns with the resolved except list. recursively apply filtering in
   *    case of nested columns in the except list (in order to rewrite structs)
   */
  override def expandStar(parameters: ExpandStarParameters): Seq[NamedExpression] = {
    // Use the expandStar method to get a seq of NamedExpressions corresponding to
    // the star expansion. This will yield a list of top-level columns from the logical plan's
    // output, or in the case of struct expansion (e.g. target=`x` for SELECT x.*) it will give
    // a seq of NamedExpressions corresponding to struct fields.
    val expandedCols = super.expandStar(parameters)
    val expandedAttributes = AttributeSeq(expandedCols.map(_.toAttribute))

    // A name with a replacement that matches two copies of one column is ambiguous, as it is for
    // two different columns with the name. `column` is the column that it resolves to, if any.
    def failIfNameMatchesCopies(exceptParts: Seq[String], column: Option[Attribute]): Unit = {
      val copies = columnCopies(exceptParts, column, expandedAttributes.attrs, parameters.resolver)
      if (copies.size > 1) {
        throw QueryCompilationErrors.ambiguousReferenceError(
          UnresolvedAttribute(exceptParts).name, copies)
      }
    }

    // With appendMissingReplacements, only the excepts that match a column replace it. The
    // replacements of the other excepts are appended after the expanded columns.
    val (presentExcepts, presentReplacements, appendedReplacements) =
      if (appendMissingReplacements) {
        val replacementList = replacements match {
          case Some(list) if list.size == excepts.size => list
          case _ => throw SparkException.internalError(
            "Appending missing replacements requires one replacement per except")
        }
        val (present, missing) = excepts.zip(replacementList).partition { case (exceptParts, _) =>
          val column = expandedAttributes.resolve(exceptParts, parameters.resolver)
          // A name that matches only tagged copies of a column resolves to none of them.
          if (column.isEmpty) failIfNameMatchesCopies(exceptParts, None)
          column.isDefined
        }
        (present.map(_._1), Some(present.map(_._2)), missing.map(_._2))
      } else {
        (excepts, replacements, Nil)
      }

    // resolve except list with respect to the expandedCols
    val resolvedExcepts = presentExcepts.map { exceptParts =>
      expandedAttributes
        .resolve(exceptParts, parameters.resolver)
        .getOrElse {
          val orderedCandidates = StringUtils.orderSuggestedIdentifiersBySimilarity(
            UnresolvedAttribute(exceptParts).name,
            expandedCols.map(a => a.qualifier :+ a.name)
          )
          // if target is defined and expandedCols does not include any Attributes,
          // it must be struct expansion;
          // give message suggesting to use unqualified names of nested fields.
          throw QueryCompilationErrors
            .unresolvedColumnError(UnresolvedAttribute(exceptParts).name, orderedCandidates)
        }
    }

    // Convert each resolved except into a pair of (col: Attribute, nestedColumn) representing the
    // top level column in expandedCols that we must 'filter' based on nestedColumn.
    @scala.annotation.tailrec
    def getRootColumn(expr: Expression, nestedColumn: Seq[String] = Nil)
      : (NamedExpression, Seq[String]) = expr match {
      // A field of a FILE is read through a GetStructField, but a FILE is not a struct whose fields
      // can be removed.
      case GetStructField(fieldExpr, _, _) if fieldExpr.dataType.isInstanceOf[FileType] =>
        throw new AnalysisException(
          errorClass = "EXCEPT_NESTED_COLUMN_INVALID_TYPE",
          messageParameters = Map(
            "columnName" -> fieldExpr.sql, "dataType" -> toSQLType(fieldExpr.dataType)))
      case GetStructField(fieldExpr, _, Some(fieldName)) =>
        getRootColumn(fieldExpr, fieldName +: nestedColumn)
      case e: NamedExpression => e -> nestedColumn
      case other: ExtractValue => throw new AnalysisException(
        errorClass = "EXCEPT_NESTED_COLUMN_INVALID_TYPE",
        messageParameters = Map("columnName" -> other.sql, "dataType" -> toSQLType(other.dataType)))
    }
    // An exceptPair represents the column in expandedCols along with the path of a nestedColumn
    // that should be except-ed. Consider two examples:
    // 1. excepting the entire col1 = (col1, Seq())
    // 2. excepting a nested field in col2, col2.a.b = (col2, Seq(a, b))
    // INVARIANT: we rely on the structure of the resolved except being an Alias of GetStructField
    // in the case of nested columns.
    val exceptPairs = resolvedExcepts.map {
      case Alias(exceptExpr, name) => getRootColumn(exceptExpr)
      case except: NamedExpression => except -> Seq.empty
    }

    // group the except pairs by the column they refer to. NOTE: no groupMap until scala 2.13
    def groupByColumn(excepts: Seq[(NamedExpression, Seq[String])])
      : AttributeMap[Seq[Seq[String]]] =
      AttributeMap(excepts.groupBy(_._1.toAttribute).transform((_, v) => v.map(_._2)))

    def overlappingExceptsError(): AnalysisException = new AnalysisException(
      errorClass = "EXCEPT_OVERLAPPING_COLUMNS",
      messageParameters = Map("columns" -> presentExcepts.map(_.mkString(".")).mkString(", ")))

    // Each replacement takes the place of the top-level column that its except names.
    val replacementsByColumn: AttributeMap[NamedExpression] = presentReplacements match {
      case Some(replacementList) =>
        assert(exceptPairs.size == replacementList.size,
          "The number of replacements must be the same as the number of excepts")
        // Overlapping excepts fail as they do without replacements, before the checks below.
        if (groupByColumn(exceptPairs).values.exists { nestedExcepts =>
            nestedExcepts.size > 1 && nestedExcepts.exists(_.isEmpty) }) {
          throw overlappingExceptsError()
        }
        if (exceptPairs.exists { case (_, nestedColumn) => nestedColumn.nonEmpty }) {
          throw SparkException.internalError(
            "An EXCEPT name with a replacement must resolve to a top-level column")
        }
        presentExcepts.zip(exceptPairs).foreach { case (exceptParts, (column, _)) =>
          failIfNameMatchesCopies(exceptParts, Some(column.toAttribute))
        }
        AttributeMap(exceptPairs.map(_._1.toAttribute).zip(replacementList))
      case None => AttributeMap.empty
    }

    // Filter columns which correspond to ones listed in the except list and return a new list of
    // columns which exclude the columns in the except list. The 'filtering' manifests as either
    // dropping the column from the list of columns we return, or rewriting the projected column in
    // order to remove excepts that refer to nested columns. For example, with the example above:
    // excepts = Seq(
    //   (col1, Seq()),    => filter col1 from the output
    //   (col2, Seq(a, b)) => rewrite col2 in the output so that it doesn't include the nested field
    // )                      corresponding to col2.a.b
    //
    // This occurs in two steps:
    // 1. group the excepts by the column they refer to (groupedExcepts)
    // 2. filter/rewrite input columns based on four cases:
    //    a. column doesn't match any groupedExcepts => column unchanged
    //    b. column exists in groupedExcepts and:
    //       i.   none of remainingExcepts are empty => recursively apply filterColumns over the
    //            struct fields in order to rewrite the struct
    //       ii.  a remainingExcept is empty, but there are multiple remainingExcepts => we must
    //            have duplicate/overlapping excepts - throw an error
    //       iii. [otherwise] remainingExcept is exactly Seq(Seq()) => this is the base 'filtering'
    //            case. we omit the column from the output (this is a column we would like to
    //            except). NOTE: this case isn't explicitly listed in the `collect` below since we
    //            'collect' columns which match the cases above and omit ones that fall into this
    //            remaining case.
    // `insideObject` is whether this EXCEPT rebuilds an OBJECT that encloses the columns, at any
    // depth. It is false for the columns that `o.* EXCEPT (n.x)` reads from the OBJECT `o`.
    def filterColumns(
        columns: Seq[NamedExpression],
        excepts: Seq[(NamedExpression, Seq[String])],
        insideObject: Boolean = false): Seq[NamedExpression] = {
      val groupedExcepts = groupByColumn(excepts)
      // map input columns while searching for the except entry corresponding to the current column
      columns.map(col => col -> groupedExcepts.get(col.toAttribute)).collect {
        // pass through columns that don't match anything in groupedExcepts
        case (col, None) => col
        // found a match but nestedExcepts has remaining excepts - recurse to rewrite the struct
        case (col, Some(nestedExcepts)) if nestedExcepts.forall(_.nonEmpty) =>
          val fields = col.dataType match {
            case StructLike(fields) => fields
            // we shouldn't be here since we EXCEPT_NEXTED_COLUMN_INVALID_TYPE in getRootColumn
            // for this case - just throw internal error
            case _ => throw SparkException.internalError("Invalid column type")
          }
          val isObject = col.dataType.isInstanceOf[SqlObjectType]
          // The guard below protects the attributes of an OBJECT, so they keep their NOT NULL.
          val source = if (isObject) KnownNotNull(col) else col
          val extractedFields = fields.zipWithIndex.map { case (f, i) =>
            Alias(GetStructField(source, i), f.name)()
          }
          val newExcepts = nestedExcepts.map { nestedExcept =>
            // INVARIANT: we cannot have duplicate column names in nested columns, thus, this `head`
            // will find the one and only column corresponding to the correct extractedField.
          extractedFields.collectFirst {
                case col if parameters.resolver(col.name, nestedExcept.head) =>
                  col.toAttribute -> nestedExcept.tail
              }.get
          }
          val newFields = filterColumns(
            extractedFields.toImmutableArraySeq, newExcepts, insideObject || isObject)
          val newStruct = CreateStruct(newFields)
          // Dropping a nested field must not change the nullness of the enclosing struct.
          // CreateStruct is never nullable, so a NULL struct would otherwise be rebuilt as a
          // non-NULL struct whose remaining fields are NULL. Guard it the same way UpdateFields
          // does for DropField. Excluding every field is the exception: the result is an empty
          // struct, which carries nothing from the input, so it is produced unconditionally.
          // TODO(SPARK-62637): guard a struct that grouping analytics later makes nullable.
          // TODO(SPARK-62638): let the optimizer see through the guard.
          val newCol = col.dataType match {
            case _: SqlObjectType =>
              // A NULL OBJECT stays NULL, also when no attribute is left, as in `object_delete`.
              // A NOT NULL `col` also gets the guard, as ROLLUP can make it nullable later, unless
              // it is inside an OBJECT that this EXCEPT rebuilds: the outermost rebuilt OBJECT is
              // always guarded, and its guard covers this case.
              val removed = newExcepts.collect { case (attribute, Nil) => attribute.exprId }.toSet
              val keptMetadata = extractedFields.zip(fields).collect {
                case (extracted, field) if !removed(extracted.exprId) => field.metadata
              }
              val guarded = if (insideObject && !col.nullable) {
                newStruct
              } else {
                CaseWhen(Seq(IsNotNull(col) -> newStruct))
              }
              StructToObject(guarded, keptMetadata.toImmutableArraySeq)
            case _ if col.nullable && newFields.nonEmpty =>
              If(IsNull(col), Literal(null, newStruct.dataType), newStruct)
            case _ => newStruct
          }
          Alias(newCol, col.name)()
        // if there are multiple nestedExcepts but one is empty we must have overlapping except
        // columns. throw an error.
        case (_, Some(nestedExcepts)) if nestedExcepts.size > 1 =>
          throw overlappingExceptsError()
        // found a match and the 'replacements' list is populated - replace the column
        case (col, Some(_)) if presentReplacements.isDefined =>
          replacementsByColumn.getOrElse(col.toAttribute, throw SparkException.internalError(
            s"Missing the replacement for the excepted column ${col.name}"))
      }
    }

    filterColumns(expandedCols, exceptPairs) ++ appendedReplacements
  }

  /**
   * Returns the columns in `columns` that `exceptParts` names, counting each copy of a column.
   * Name resolution finds one `column` for all the copies, and none when the name matches only
   * tagged copies. A copy is either the same attribute, as in `SELECT x, x`, or a column that the
   * name matches and that has the `__is_duplicate` tag, which name resolution skips when the name
   * matches other columns. [[DeduplicateUnionChildOutput]] tags the second copy of a column that
   * a UNION branch outputs twice, after giving it a new ExprId.
   */
  private def columnCopies(
      exceptParts: Seq[String],
      column: Option[Attribute],
      columns: Seq[Attribute],
      resolver: Resolver): Seq[Attribute] = {
    columns.filter { c =>
      column.exists(c.semanticEquals) || (c.metadata.contains("__is_duplicate") &&
        AttributeSeq(Seq(c)).resolve(exceptParts, resolver).isDefined)
    }
  }
}

/**
 * Represents some of the input attributes to a given relational operator, for example in
 * `df.withColumn`.
 *
 * @param colNames a list of column names that should be replaced or produced.
 *
 * @param exprs the corresponding expressions for `colNames`.
 *
 * @param explicitMetadata an optional list of explicit metadata to associate with the columns.
 */
case class UnresolvedStarWithColumns(
     colNames: Seq[String],
     exprs: Seq[Expression],
     explicitMetadata: Option[Seq[Metadata]] = None)
  extends UnresolvedStarBase {

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_STAR_WITH_COLUMNS)

  override def target: Option[Seq[String]] = None
  override def children: Seq[Expression] = exprs

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): UnresolvedStarWithColumns =
    copy(exprs = newChildren)

  override def expandStar(parameters: ExpandStarParameters): Seq[NamedExpression] = {
    assert(colNames.size == exprs.size,
      s"The size of column names: ${colNames.size} isn't equal to " +
        s"the size of expressions: ${exprs.size}")
    explicitMetadata.foreach { m =>
      assert(colNames.size == m.size,
        s"The size of column names: ${colNames.size} isn't equal to " +
          s"the size of metadata elements: ${m.size}")
    }

    SchemaUtils.checkColumnNameDuplication(colNames, parameters.resolver)

    val expandedCols = super.expandStar(parameters)

    val columnSeq = explicitMetadata match {
      case Some(ms) => colNames.zip(exprs).zip(ms.map(Some(_)))
      case _ => colNames.zip(exprs).map((_, None))
    }

    val replacedAndExistingColumns = expandedCols.map { field =>
      columnSeq.find { case ((colName, _), _) =>
        parameters.resolver(field.name, colName)
      } match {
        case Some(((colName, expr), m)) => Alias(expr, colName)(explicitMetadata = m)
        case _ => field
      }
    }

    val newColumns = columnSeq.filter { case ((colName, _), _) =>
      !expandedCols.exists(f => parameters.resolver(f.name, colName))
    }.map {
      case ((colName, expr), m) => Alias(expr, colName)(explicitMetadata = m)
    }

    replacedAndExistingColumns ++ newColumns
  }

  override def toString: String = super[Expression].toString
}

/**
 * Represents some of the input attributes to a given relational operator, for example in
 * `df.withColumnRenamed`.
 *
 * @param existingNames a list of column names that should be replaced.
 *                      If the column does not exist, it is ignored.
 *
 * @param newNames a list of new column names that should be used to replace the existing columns.
 */
case class UnresolvedStarWithColumnsRenames(
    existingNames: Seq[String],
    newNames: Seq[String])
  extends LeafExpression with UnresolvedStarBase {

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_STAR_WITH_COLUMNS_RENAMES)

  override def target: Option[Seq[String]] = None

  override def expandStar(parameters: ExpandStarParameters): Seq[NamedExpression] = {
    assert(existingNames.size == newNames.size,
      s"The size of existing column names: ${existingNames.size} isn't equal to " +
        s"the size of new column names: ${newNames.size}")

    val expandedCols = super.expandStar(parameters)

    existingNames.zip(newNames).foldLeft(expandedCols) {
      case (attrs, (existingName, newName)) =>
        attrs.map(attr =>
          if (parameters.resolver(attr.name, existingName)) {
            Alias(attr, newName)()
          } else {
            attr
          }
        )
    }
  }

  override def toString: String = super[LeafExpression].toString
}

/**
 * Represents all of the input attributes to a given relational operator, for example in
 * "SELECT * FROM ...".
 *
 * This is also used to expand structs. For example:
 * "SELECT record.* from (SELECT struct(a,b,c) as record ...)
 *
 * @param target an optional name that should be the target of the expansion.  If omitted all
 *              targets' columns are produced. This can either be a table name or struct name. This
 *              is a list of identifiers that is the path of the expansion.
 */
case class UnresolvedStar(target: Option[Seq[String]])
  extends LeafExpression with UnresolvedStarBase {

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_STAR)
}

/**
 * Represents all of the input attributes to a given relational operator, for example in
 * "SELECT `(id)?+.+` FROM ...".
 *
 * @param table an optional table that should be the target of the expansion.  If omitted all
 *              tables' columns are produced.
 */
case class UnresolvedRegex(regexPattern: String, table: Option[String], caseSensitive: Boolean)
  extends LeafExpression with Star with Unevaluable {

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_REGEX)

  override def expandStar(parameters: ExpandStarParameters): Seq[NamedExpression] = {
    val pattern = if (caseSensitive) regexPattern else s"(?i)$regexPattern"
    table match {
      // If there is no table specified, use all input attributes that match expr
      case None => parameters.childOperatorOutput.filter(_.name.matches(pattern))
      // If there is a table, pick out attributes that are part of this table that match expr
      case Some(t) =>
        parameters.childOperatorOutput.filter(a => a.qualifier.nonEmpty &&
          parameters.resolver(a.qualifier.last, t)).filter(_.name.matches(pattern))
    }
  }

  override def toString: String = table.map(_ + "." + regexPattern).getOrElse(regexPattern)
}

/**
 * Used to assign new names to Generator's output, such as hive udtf.
 * For example the SQL expression "stack(2, key, value, key, value) as (a, b)" could be represented
 * as follows:
 *  MultiAlias(stack_function, Seq(a, b))
 *

 * @param child the computation being performed
 * @param names the names to be associated with each output of computing [[child]].
 */
case class MultiAlias(child: Expression, names: Seq[String])
  extends UnaryExpression with NamedExpression with Unevaluable {

  override def name: String = throw new UnresolvedException("name")

  override def exprId: ExprId = throw new UnresolvedException("exprId")

  override def dataType: DataType = throw new UnresolvedException("dataType")

  override def nullable: Boolean = throw new UnresolvedException("nullable")

  override def qualifier: Seq[String] = throw new UnresolvedException("qualifier")

  override def toAttribute: Attribute = throw new UnresolvedException("toAttribute")

  override def newInstance(): NamedExpression = throw new UnresolvedException("newInstance")

  final override val nodePatterns: Seq[TreePattern] = Seq(MULTI_ALIAS)

  override lazy val resolved = false

  override def toString: String = s"$child AS ${names.mkString("(", ", ", ")")}"

  override protected def withNewChildInternal(newChild: Expression): MultiAlias =
    copy(child = newChild)
}

/**
 * Represents all the resolved input attributes to a given relational operator. This is used
 * in the data frame DSL.
 *
 * @param expressions Expressions to expand.
 */
case class ResolvedStar(expressions: Seq[NamedExpression])
  extends LeafExpression with Star with Unevaluable {
  final override val nodePatterns: Seq[TreePattern] = Seq(RESOLVED_STAR)
  override def newInstance(): NamedExpression = throw new UnresolvedException("newInstance")
  override def expandStar(parameters: ExpandStarParameters): Seq[NamedExpression] = expressions
  override def toString: String = expressions.mkString("ResolvedStar(", ", ", ")")
}

/**
 * Represents all input attributes to a given relational operator.
 * This is used in Spark Connect dataframe, for example:
 *    df1 = spark.createDataFrame([{"id": 1}])
 *    df2 = spark.createDataFrame([{"id": 1, "val": "v"}])
 *    df1.join(df2, "id").select(df1["*"])
 * @param planId the plan id of target node.
 */
case class UnresolvedDataFrameStar(planId: Long)
  extends LeafExpression with Unevaluable {
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override lazy val resolved = false
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_DF_STAR)
  override def toString: String = "UnresolvedDataFrameStar"
}

/**
 * Extracts a value or values from an Expression
 *
 * @param child The expression to extract value from,
 *              can be Map, Array, Struct or array of Structs.
 * @param extraction The expression to describe the extraction,
 *                   can be key of Map, index of Array, field name of Struct.
 */
case class UnresolvedExtractValue(child: Expression, extraction: Expression)
  extends BinaryExpression with Unevaluable {

  override def left: Expression = child
  override def right: Expression = extraction

  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override lazy val resolved = false

  override def toString: String = s"$child[$extraction]"
  override def sql: String = s"${child.sql}[${extraction.sql}]"

  override protected def withNewChildrenInternal(
    newLeft: Expression, newRight: Expression): UnresolvedExtractValue = {
      copy(child = newLeft, extraction = newRight)
  }
}

/**
 * Holds the expression that has yet to be aliased.
 *
 * @param child The computation that is needs to be resolved during analysis.
 * @param aliasFunc The function if specified to be called to generate an alias to associate
 *                  with the result of computing [[child]]
 *
 */
case class UnresolvedAlias(
    child: Expression,
    aliasFunc: Option[Expression => String] = None)
  extends UnaryExpression with NamedExpression with Unevaluable {

  override def toAttribute: Attribute = throw new UnresolvedException("toAttribute")
  override def qualifier: Seq[String] = throw new UnresolvedException("qualifier")
  override def exprId: ExprId = throw new UnresolvedException("exprId")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def name: String = throw new UnresolvedException("name")
  override def newInstance(): NamedExpression = throw new UnresolvedException("newInstance")
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_ALIAS)

  override lazy val resolved = false

  override def toString: String = s"$prettyName(${child.toString})"

  override protected def withNewChildInternal(newChild: Expression): UnresolvedAlias =
    copy(child = newChild)
}

/**
 * Aliased column names resolved by positions for subquery. We could add alias names for output
 * columns in the subquery:
 * {{{
 *   // Assign alias names for output columns
 *   SELECT col1, col2 FROM testData AS t(col1, col2);
 * }}}
 *
 * @param outputColumnNames the [[LogicalPlan]] on which this subquery column aliases apply.
 * @param child the logical plan of this subquery.
 */
case class UnresolvedSubqueryColumnAliases(
    outputColumnNames: Seq[String],
    child: LogicalPlan)
  extends UnresolvedUnaryNode {

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_SUBQUERY_COLUMN_ALIAS)

  override protected def withNewChildInternal(
    newChild: LogicalPlan): UnresolvedSubqueryColumnAliases = copy(child = newChild)
}

/**
 * The rows of bucket `bucket`, from 1 to `numBuckets`, when the values of `column` are hashed into
 * `numBuckets` buckets. It becomes a [[Filter]] once `column` is found in the output of `child`.
 */
case class UnresolvedBucketSample(
    bucket: Int,
    numBuckets: Int,
    column: UnresolvedAttribute,
    child: LogicalPlan)
  extends UnresolvedUnaryNode {

  def toFilter(resolvedColumn: Expression): Filter = {
    val bucketId = HashPartitioning(Seq(resolvedColumn), numBuckets).partitionIdExpression
    Filter(EqualTo(bucketId, Literal(bucket - 1)), child)
  }

  override protected def withNewChildInternal(newChild: LogicalPlan): UnresolvedBucketSample =
    copy(child = newChild)
}

/**
 * Holds the deserializer expression and the attributes that are available during the resolution
 * for it.  Deserializer expression is a special kind of expression that is not always resolved by
 * children output, but by given attributes, e.g. the `keyDeserializer` in `MapGroups` should be
 * resolved by `groupingAttributes` instead of children output.
 *
 * @param deserializer The unresolved deserializer expression
 * @param inputAttributes The input attributes used to resolve deserializer expression, can be empty
 *                        if we want to resolve deserializer by children output.
 */
case class UnresolvedDeserializer(deserializer: Expression, inputAttributes: Seq[Attribute] = Nil)
  extends UnaryExpression with Unevaluable with NonSQLExpression {
  // The input attributes used to resolve deserializer expression must be all resolved.
  require(inputAttributes.forall(_.resolved), "Input attributes must all be resolved.")

  override def child: Expression = deserializer
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override lazy val resolved = false
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_DESERIALIZER)

  override protected def withNewChildInternal(newChild: Expression): UnresolvedDeserializer =
    copy(deserializer = newChild)
}

case class GetColumnByOrdinal(ordinal: Int, dataType: DataType) extends LeafExpression
  with Unevaluable with NonSQLExpression {
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override lazy val resolved = false
}

case class GetViewColumnByNameAndOrdinal(
    viewName: String,
    colName: String,
    ordinal: Int,
    expectedNumCandidates: Int,
    // viewDDL is used to help user fix incompatible schema issue for permanent views
    // it will be None for temp views.
    viewDDL: Option[String])
  extends LeafExpression with Unevaluable with NonSQLExpression {
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override lazy val resolved = false
  override def stringArgs: Iterator[Any] = super.stringArgs.toSeq.dropRight(1).iterator
}

/**
 * Represents unresolved ordinal used in order by or group by.
 *
 * For example:
 * {{{
 *   select a from table order by 1
 *   select a   from table group by 1
 * }}}
 * @param ordinal ordinal starts from 1, instead of 0
 */
case class UnresolvedOrdinal(ordinal: Int)
    extends LeafExpression with Unevaluable with NonSQLExpression {
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override lazy val resolved = false
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_ORDINAL)
}

/**
 * Represents an unresolved ordinal used in the GROUP BY clause of a SQL pipe aggregate operator
 * ("|> AGGREGATE").
 *
 * In this context, the ordinal refers to the one-based position of the column in the input
 * relation. Note that this behavior is different from GROUP BY ordinals in regular SQL, wherein the
 * ordinal refers to the one-based position of the column in the SELECT clause.
 *
 * For example:
 * {{{
 *   values ('abc', 'def') tab(x, y)
 *   |> aggregate sum(x) group by 2
 * }}}
 * @param ordinal ordinal starts from 1, instead of 0
 */
case class UnresolvedPipeAggregateOrdinal(ordinal: Int)
  extends LeafExpression with NamedExpression with Unevaluable with NonSQLExpression {
  override def toAttribute: Attribute = throw new UnresolvedException("toAttribute")
  override def qualifier: Seq[String] = throw new UnresolvedException("qualifier")
  override def exprId: ExprId = throw new UnresolvedException("exprId")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def name: String = throw new UnresolvedException("name")
  override def newInstance(): NamedExpression = throw new UnresolvedException("newInstance")
  override lazy val resolved = false
}

/**
 * Represents unresolved having clause, the child for it can be Aggregate, GroupingSets, Rollup
 * and Cube. It is turned by the analyzer into a Filter.
 */
case class UnresolvedHaving(
    havingCondition: Expression,
    child: LogicalPlan)
  extends UnresolvedUnaryNode {
  override protected def withNewChildInternal(newChild: LogicalPlan): UnresolvedHaving =
    copy(child = newChild)
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_HAVING)
}

/**
 * Represents an unresolved QUALIFY clause. It is resolved by the analyzer into a Filter
 * placed after window functions have been materialized.
 */
case class UnresolvedQualify(condition: Expression, child: LogicalPlan) extends UnaryNode {
  override lazy val resolved: Boolean = false
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): UnresolvedQualify =
    copy(child = newChild)
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_QUALIFY)
}

/**
 * An unresolved logical plan for `dropDuplicates` / `dropDuplicatesWithinWatermark`. It holds the
 * user-requested deduplication columns (by name, or "all columns") and is resolved by the
 * `ResolveDeduplicate` analyzer rule into a [[Deduplicate]] / [[DeduplicateWithinWatermark]].
 *
 * Resolving the keys in the analyzer (rather than eagerly in the DataFrame API or the Spark Connect
 * planner) lets both engines share one resolution with a stable key order. A stable order matters
 * for streaming deduplication, whose state store binds keys by position: a different key order
 * across restarts would break state-store key-schema compatibility. See SPARK-57489.
 *
 * @param keySpec which columns form the deduplication key (an explicit set, or all columns).
 * @param withinWatermark when true, resolves to `DeduplicateWithinWatermark`.
 * @param viaSparkClassic whether the deduplication was requested via Spark Classic
 *   (`Dataset.dropDuplicates*`, true) or Spark Connect (`transformDeduplicate`, false). This only
 *   matters on the legacy-fallback path, consulted ONLY when the deterministic key order is
 *   disabled (an existing query restored from a checkpoint that predates this change): Spark
 *   Classic reproduces its legacy resolution (`toSet`-based dedup, `Set` order) while Spark
 *   Connect reproduces its own (no dedup, input order). Ignored on the deterministic path.
 */
case class UnresolvedDeduplicate(
    keySpec: DeduplicateKeySpec,
    withinWatermark: Boolean,
    viaSparkClassic: Boolean,
    child: LogicalPlan) extends UnaryNode {
  override lazy val resolved: Boolean = false
  override def output: Seq[Attribute] = child.output
  override protected def withNewChildInternal(newChild: LogicalPlan): UnresolvedDeduplicate =
    copy(child = newChild)
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_DEDUPLICATE)
}

/**
 * A place holder expression used in random functions, will be replaced after analyze.
 */
case object UnresolvedSeed extends LeafExpression with Unevaluable {
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override lazy val resolved = false
}

/**
 * An intermediate expression to hold a resolved (nested) column. Some rules may need to undo the
 * column resolution and use this expression to keep the original column name, or redo the column
 * resolution with a different priority if the analyzer has tried to resolve it with the default
 * priority before but failed (i.e. `hasTried` is true).
 */
case class TempResolvedColumn(
    child: Expression,
    nameParts: Seq[String],
    hasTried: Boolean = false) extends UnaryExpression
  with Unevaluable {
  // If it has been tried to be resolved but failed, mark it as unresolved so that other rules can
  // try to resolve it again.
  override lazy val resolved = child.resolved && !hasTried
  override lazy val canonicalized = child.canonicalized
  override def dataType: DataType = child.dataType
  override def nullable: Boolean = child.nullable
  // `TempResolvedColumn` is logically a leaf node. We should not count it as a missing reference
  // when resolving Filter/Sort/RepartitionByExpression. However, we should not make it a real
  // leaf node, as rules that update expr IDs should update `TempResolvedColumn.child` as well.
  override def references: AttributeSet = AttributeSet.empty
  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(child = newChild)
  final override val nodePatterns: Seq[TreePattern] = Seq(TEMP_RESOLVED_COLUMN)

  /**
   * This column as it was created, before type coercion, and the expression hosting it then. Type
   * coercion casts the expressions around the column for its type, but if
   * `ResolveAggregateFunctions` marks it as tried, `ResolveReferences` can re-resolve the name to
   * an expression of another type, e.g. a SELECT alias in HAVING, an outer reference or a session
   * variable. `ResolveAggregateFunctions` then goes back to that expression, with the same columns
   * marked as tried, so that type coercion runs again after they are re-resolved. Copies of the
   * column, e.g. when type coercion changes its child, keep it. It is not a tree node tag, as tags
   * are also copied to the expression that replaces the column.
   *
   * The record is taken when `resolveColWithAgg` creates the column, for `ResolveReferences` or,
   * for HAVING over grouping sets, `ResolveGroupingAnalytics`, so going back undoes every rewrite
   * of the expression made after that, not only type coercion. Each rule that can run between the
   * record and the decision must run again, cheaply, on the expression the analyzer goes back to,
   * or be handled or named here:
   *  - A subquery that `ResolveSubquery` resolves after the record is carried into it, so that it
   *    is not analyzed again, by a rule that runs directly after `ResolveSubquery`, before any
   *    type coercion rule can cast the subquery for the column's type.
   *  - Collation type coercion caches the collation context of each node in a tree node tag,
   *    which copies of the column keep. Going back removes these tags, so the re-resolved name
   *    gets its own context.
   *  - `BindParameters` binds parameter markers only once, so nothing is recorded while the
   *    expression holds one, which happens whenever the analyzer rather than the parser binds
   *    them, e.g. under `spark.sql.legacy.parameterSubstitution.constantsOnly` or for the
   *    deferred `OPEN ... USING` arguments of `parse_sql`'s cursor analysis.
   *  - The record keeps the expression IDs of when it was taken. `DeduplicateRelations` can renew
   *    them in between, e.g. for a subtree on both sides of a join, so going back takes the
   *    current IDs from the copies of the columns and from the current expression, also for the
   *    outer references inside the plans of its subqueries. When an attribute is still not
   *    current, or the outer references inside a subquery's plan to attributes outside of it
   *    don't match those of the current expression's subquery, the analyzer keeps the expression
   *    after type coercion instead.
   *  - The 'Resolve Optional References' batch replaces an optional reference to a missing column,
   *    such as `x?`, with a NULL and runs the Resolution batch again. Going back brings the
   *    reference back, so that batch replaces it again and runs the Resolution batch once more.
   */
  @transient private[analysis] var beforeTypeCoercion:
    Option[TempResolvedColumnBeforeTypeCoercion] = None

  override def copyTagsFrom(other: Expression): Unit = {
    super.copyTagsFrom(other)
    other match {
      case t: TempResolvedColumn if beforeTypeCoercion.isEmpty =>
        beforeTypeCoercion = t.beforeTypeCoercion
      case _ =>
    }
  }
}

/** See `TempResolvedColumn.beforeTypeCoercion`. `column` is a node of `host`. */
private[analysis] case class TempResolvedColumnBeforeTypeCoercion(
    host: Expression,
    column: TempResolvedColumn)

/**
 * A place holder expression used in inverse distribution functions,
 * will be replaced after analyze.
 */
case object UnresolvedWithinGroup extends LeafExpression with Unevaluable {
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override lazy val resolved = false
}

case class UnresolvedTranspose(
    indices: Seq[Expression],
    child: LogicalPlan
) extends UnresolvedUnaryNode {
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_TRANSPOSE)

  override protected def withNewChildInternal(newChild: LogicalPlan): UnresolvedTranspose =
    copy(child = newChild)
}

// A marker node to indicate that the logical plan containing this expression should be lazily
// analyzed in the DataFrame. This node will be removed at the beginning of analysis.
case class LazyExpression(child: Expression) extends UnaryExpression with Unevaluable {
  override lazy val resolved: Boolean = false
  override def dataType: DataType = child.dataType
  override protected def withNewChildInternal(newChild: Expression): Expression = {
    copy(child = newChild)
  }
  final override val nodePatterns: Seq[TreePattern] = Seq(LAZY_EXPRESSION)
}

trait UnresolvedPlanId extends LeafExpression with Unevaluable {
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override def dataType: DataType = throw new UnresolvedException("dataType")
  override lazy val resolved = false

  def planId: Long
  def withPlan(plan: LogicalPlan): Expression

  final override val nodePatterns: Seq[TreePattern] =
    Seq(UNRESOLVED_PLAN_ID) ++ nodePatternsInternal()

  // Subclasses can override this function to provide more TreePatterns.
  def nodePatternsInternal(): Seq[TreePattern] = Seq()
}

/**
 * Logical plan representing execute immediate query.
 *
 * @param sqlStmtStr the query expression (first child)
 * @param args parameters from USING clause (subsequent children)
 * @param targetVariables variables to store the result of the query
 */
case class UnresolvedExecuteImmediate(
    sqlStmtStr: Expression,
    args: Seq[Expression],
    targetVariables: Seq[Expression])
  extends UnresolvedLeafNode with SupportsSubquery {

  final override val nodePatterns: Seq[TreePattern] = Seq(EXECUTE_IMMEDIATE)
}

case class UnresolvedEventTimeWatermark(
    eventTimeColExpr: NamedExpression,
    delay: CalendarInterval,
    child: LogicalPlan)
  extends UnresolvedUnaryNode {

  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_EVENT_TIME_WATERMARK)

  override protected def withNewChildInternal(
      newChild: LogicalPlan): UnresolvedEventTimeWatermark = copy(child = newChild)
}
