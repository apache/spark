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

package org.apache.spark.sql.catalyst.expressions

import scala.util.control.NonFatal

import com.fasterxml.jackson.core.{JsonFactory, JsonProcessingException}

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, TypeCheckResult, UnresolvedException, UnresolvedFunction}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, CodeGenerator, CodegenFallback, ExprCode, FalseLiteral}
import org.apache.spark.sql.catalyst.expressions.codegen.Block.BlockHelper
import org.apache.spark.sql.catalyst.expressions.json.{GetJsonObjectEvaluator, JsonExpressionUtils,
  JsonObjectEvaluator, JsonPathParser, JsonPathResult, JsonQueryLookup, JsonTableEvaluator,
  JsonTableLevel, JsonTableNestedPath, JsonTableRow, JsonToStructsEvaluator, JsonTupleEvaluator,
  JsonValueLookup, MultiGetJsonObjectEvaluator, PathInstruction, SchemaOfJsonEvaluator,
  StructsToJsonEvaluator}
import org.apache.spark.sql.catalyst.expressions.objects.{Invoke, StaticInvoke}
import org.apache.spark.sql.catalyst.json._
import org.apache.spark.sql.catalyst.trees.CurrentOrigin
import org.apache.spark.sql.catalyst.trees.TreePattern.{GET_JSON_OBJECT, JSON_TO_STRUCT,
  RUNTIME_REPLACEABLE, TreePattern, UNRESOLVED_JSON_CONSTRUCTOR}
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, GenericArrayData}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryErrorsBase, QueryExecutionErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.types.StringTypeWithCollation
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.Utils

/**
 * Extracts json object from a json string based on json path specified, and returns json string
 * of the extracted json object. It will return null if the input json string is invalid.
 */
@ExpressionDescription(
  usage = "_FUNC_(json_txt, path) - Extracts a json object from `path`.",
  arguments = """
    Arguments:
      * json_txt - The JSON text to extract from.
        An expression that evaluates to a string.
      * path - The path identifying the JSON object to extract.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('{"a":"b"}', '$.a');
       b
      > SELECT _FUNC_('[{"a":"b"},{"a":"c"}]', '$[0].a');
       b
      > SELECT _FUNC_('[{"a":"b"},{"a":"c"}]', '$[*].a');
       ["b","c"]
  """,
  group = "json_funcs",
  since = "1.5.0")
case class GetJsonObject(json: Expression, path: Expression)
  extends BinaryExpression
  with ExpectsInputTypes
  with DefaultStringProducingExpression {

  override def left: Expression = json
  override def right: Expression = path
  override def inputTypes: Seq[AbstractDataType] =
    Seq(
      StringTypeWithCollation(supportsTrimCollation = true),
      StringTypeWithCollation(supportsTrimCollation = true))
  override def nullable: Boolean = true
  override def prettyName: String = "get_json_object"

  final override val nodePatterns: Seq[TreePattern] = Seq(GET_JSON_OBJECT)

  @transient
  private lazy val evaluator = if (path.foldable) {
    new GetJsonObjectEvaluator(path.eval().asInstanceOf[UTF8String])
  } else {
    new GetJsonObjectEvaluator()
  }
  override def stateful: Boolean = true

  override def eval(input: InternalRow): Any = {
    evaluator.setJson(json.eval(input).asInstanceOf[UTF8String])
    if (!path.foldable) {
      evaluator.setPath(path.eval(input).asInstanceOf[UTF8String])
    }
    evaluator.evaluate()
  }

  protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val evaluatorClass = classOf[GetJsonObjectEvaluator].getName
    val foldablePath = ExprUtils.tryEvalFoldable(path)
    val initEvaluator = foldablePath match {
      case Some(cachedPath) if cachedPath != null =>
        val refCachedPath = ctx.addReferenceObj("cachedPath", cachedPath)
        s"new $evaluatorClass($refCachedPath)"
      case _ => s"new $evaluatorClass()"
    }
    val evaluator = ctx.addMutableState(evaluatorClass, "evaluator",
      v => s"""$v = $initEvaluator;""", forceInline = true)

    val jsonEval = json.genCode(ctx)
    val pathEval = path.genCode(ctx)

    val setJson =
      s"""
         |if (${jsonEval.isNull}) {
         |  $evaluator.setJson(null);
         |} else {
         |  $evaluator.setJson(${jsonEval.value});
         |}
         |""".stripMargin
    val setPath = if (foldablePath.isEmpty) {
      s"""
         |if (${pathEval.isNull}) {
         |  $evaluator.setPath(null);
         |} else {
         |  $evaluator.setPath(${pathEval.value});
         |}
         |""".stripMargin
    } else {
      ""
    }

    val resultType = CodeGenerator.boxedType(dataType)
    val resultTerm = ctx.freshName("result")
    ev.copy(code =
      code"""
         |${jsonEval.code}
         |${pathEval.code}
         |$setJson
         |$setPath
         |$resultType $resultTerm = ($resultType) $evaluator.evaluate();
         |boolean ${ev.isNull} = $resultTerm == null;
         |${CodeGenerator.javaType(dataType)} ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
         |if (!${ev.isNull}) {
         |  ${ev.value} = $resultTerm;
         |}
         |""".stripMargin
    )
  }

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): GetJsonObject =
    copy(json = newLeft, path = newRight)
}

object GetJsonObject {
  import PathInstruction._

  private[sql] sealed trait SimpleJsonPathSegment
  private[sql] case class NamedPathSegment(name: String) extends SimpleJsonPathSegment
  private[sql] case class IndexedPathSegment(index: Long) extends SimpleJsonPathSegment

  private[sql] def simplePath(path: UTF8String): Option[Seq[SimpleJsonPathSegment]] = {
    try {
      Option(path).flatMap(value => JsonPathParser.parse(value.toString)).flatMap { instructions =>
        val segments = instructions.grouped(2).map {
          case List(Key, Named(fieldName)) => Some(NamedPathSegment(fieldName))
          case List(Subscript, Index(index)) if index >= 0 => Some(IndexedPathSegment(index))
          case _ => None
        }.toSeq
        if (segments.nonEmpty && segments.forall(_.isDefined)) Some(segments.flatten) else None
      }
    } catch {
      // Numeric subscripts are parsed as Long and can overflow before the parser returns None.
      case _: NumberFormatException => None
    }
  }

}

/**
 * Extracts multiple simple object-key and array-index paths from a JSON string in one parse. This
 * is an internal expression used to share sibling [[GetJsonObject]] expressions; unsupported and
 * prefix-conflicting JSON paths remain as independent GetJsonObject expressions.
 */
case class MultiGetJsonObject(
    json: Expression,
    fallbackPaths: Seq[String])
  extends UnaryExpression
  with ExpectsInputTypes {

  // OptimizeCsvJsonExprs caps shared path depth to keep evaluator recursion stack-safe.
  require(fallbackPaths.nonEmpty)

  override def child: Expression = json

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeWithCollation(supportsTrimCollation = true))

  override lazy val dataType: DataType = StructType(fallbackPaths.indices.map { index =>
    StructField(s"_$index", StringType, nullable = true)
  })

  override def nullable: Boolean = true

  // This internal unary expression always returns null when its JSON child is null.
  override def nullIntolerant: Boolean = true

  override def prettyName: String = "multi_get_json_object"

  final override val nodePatterns: Seq[TreePattern] = Seq(GET_JSON_OBJECT)

  @transient
  private lazy val simplePaths = fallbackPaths.map { path =>
    GetJsonObject.simplePath(UTF8String.fromString(path)).getOrElse {
      throw new IllegalArgumentException(s"Unsupported shared JSON path: $path")
    }
  }

  override def stateful: Boolean = true

  @transient
  private lazy val evaluator = MultiGetJsonObjectEvaluator(
    fallbackPaths.map(UTF8String.fromString),
    simplePaths)

  override def eval(input: InternalRow): Any = {
    evaluator.evaluate(json.eval(input).asInstanceOf[UTF8String])
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val refEvaluator = ctx.addReferenceObj("evaluator", evaluator)
    val jsonEval = json.genCode(ctx)
    val resultType = CodeGenerator.javaType(dataType)
    ev.copy(code = code"""
       |${jsonEval.code}
       |boolean ${ev.isNull} = ${jsonEval.isNull};
       |$resultType ${ev.value} = ${CodeGenerator.defaultValue(dataType)};
       |if (!${ev.isNull}) {
       |  ${ev.value} = ($resultType) $refEvaluator.evaluate(${jsonEval.value});
       |  ${ev.isNull} = ${ev.value} == null;
       |}
       |""".stripMargin)
  }

  override protected def withNewChildInternal(newChild: Expression): MultiGetJsonObject =
    copy(json = newChild)
}

// scalastyle:off line.size.limit line.contains.tab
@ExpressionDescription(
  usage = "_FUNC_(jsonStr, p1, p2, ..., pn) - Returns a tuple like the function get_json_object, but it takes multiple names. All the input parameters and output column types are string.",
  arguments = """
    Arguments:
      * jsonStr - A JSON string to extract fields from.
      * pN - The field names to extract. Each name yields one output column with
          the corresponding field value.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('{"a":1, "b":2}', 'a', 'b');
       1	2
  """,
  group = "json_funcs",
  since = "1.6.0")
// scalastyle:on line.size.limit line.contains.tab
case class JsonTuple(children: Seq[Expression])
  extends Generator
  with QueryErrorsBase {

  override def nullable: Boolean = {
    // A row is always returned.
    false
  }

  // The json body is the first child.
  @transient private lazy val jsonExpr: Expression = children.head

  // The fields to query are the remaining children.
  @transient private lazy val fieldExpressions: Seq[Expression] = children.tail

  // Eagerly evaluate any foldable the field names.
  @transient private lazy val foldableFieldNames: Array[Option[String]] = {
    fieldExpressions.map {
      case expr if expr.foldable => Option(expr.eval()).map(_.asInstanceOf[UTF8String].toString)
      case _ => null
    }.toArray
  }

  // The extracted fields are values from inside the JSON document, so they do not carry the
  // CHAR(n)/VARCHAR(n) length of the document itself. ImplicitTypeCoercion promotes CHAR/VARCHAR
  // children to STRING without applying general implicit casts or rewriting untyped NULL.
  private lazy val fieldType: DataType =
    children.head.dataType

  override def elementSchema: StructType = StructType(fieldExpressions.zipWithIndex.map {
    case (_, idx) => StructField(s"c$idx", fieldType, nullable = true)
  })

  override def prettyName: String = "json_tuple"

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.length < 2) {
      throw QueryCompilationErrors.wrongNumArgsError(
        toSQLId(prettyName), Seq("> 1"), children.length
      )
    } else if (
      children.forall(
        child => StringTypeWithCollation(supportsTrimCollation = true)
          .acceptsType(child.dataType))) {
      TypeCheckResult.TypeCheckSuccess
    } else {
      DataTypeMismatch(
        errorSubClass = "NON_STRING_TYPE",
        messageParameters = Map("funcName" -> toSQLId(prettyName)))
    }
  }

  @transient
  private lazy val evaluator: JsonTupleEvaluator = JsonTupleEvaluator(foldableFieldNames)
  override def stateful: Boolean = true

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    val json = jsonExpr.eval(input).asInstanceOf[UTF8String]
    val filedNames = fieldExpressions.map(_.eval(input).asInstanceOf[UTF8String]).toArray
    evaluator.evaluate(json, filedNames)
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val refEvaluator = ctx.addReferenceObj("evaluator", evaluator)
    val jsonEval = jsonExpr.genCode(ctx)
    val filedNamesTerm = ctx.freshName("fieldNames")
    val fieldNamesEval = fieldExpressions.map(_.genCode(ctx))
    val wrapperClass = classOf[IterableOnce[_]].getName
    val setFieldNames = fieldNamesEval.zipWithIndex.map {
      case (fieldNameEval, idx) =>
        s"""
           |if (${fieldNameEval.isNull}) {
           |  $filedNamesTerm[$idx] = null;
           |} else {
           |  $filedNamesTerm[$idx] = ${fieldNameEval.value};
           |}
           |""".stripMargin
    }
    ev.copy(code =
      code"""
         |UTF8String[] $filedNamesTerm = new UTF8String[${fieldExpressions.length}];
         |${jsonEval.code}
         |${fieldNamesEval.map(_.code).mkString("\n")}
         |${setFieldNames.mkString("\n")}
         |boolean ${ev.isNull} = false;
         |$wrapperClass<InternalRow> ${ev.value} =
         |  $refEvaluator.evaluate(${jsonEval.value}, $filedNamesTerm);
         |""".stripMargin)
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): JsonTuple =
    copy(children = newChildren)
}

/**
 * The kind of a single `JSON_TABLE` column.
 */
sealed trait JsonTableColumnKind
object JsonTableColumnKind {
  /** A `FOR ORDINALITY` column: a 1-based sequential row counter. */
  case object Ordinality extends JsonTableColumnKind
  /** A regular value column: extracts the value at `path` and casts it to `dataType`. */
  case object Value extends JsonTableColumnKind
  /** An `EXISTS` column: true when `path` matches, cast to `dataType`. */
  case object Exists extends JsonTableColumnKind
}

/**
 * An entry of a `JSON_TABLE` COLUMNS clause: a [[JsonTableColumn]] or a [[JsonTableNestedColumns]].
 */
sealed trait JsonTableColumnDefinition

object JsonTableColumnDefinition {
  /** The output columns of `definitions`: their columns, depth-first in declaration order. */
  def flatten(definitions: Seq[JsonTableColumnDefinition]): Seq[JsonTableColumn] = {
    val columns = Seq.newBuilder[JsonTableColumn]
    foreachColumn(definitions)((c, _) => columns += c)
    columns.result()
  }

  /** Calls `f` on each column in [[flatten]] order, with whether it is in a nested clause. */
  def foreachColumn(definitions: Seq[JsonTableColumnDefinition])(
      f: (JsonTableColumn, Boolean) => Unit): Unit = {
    def walk(definitions: Seq[JsonTableColumnDefinition], nested: Boolean): Unit =
      definitions.foreach {
        case c: JsonTableColumn => f(c, nested)
        case n: JsonTableNestedColumns => walk(n.columns, nested = true)
      }
    walk(definitions, nested = false)
  }
}

/**
 * A single column definition of a `JSON_TABLE` invocation.
 *
 * @param name     the output column name
 * @param dataType the declared Spark type of the column (LongType for ORDINALITY columns)
 * @param path     the SQL/JSON path relative to a row item; None for ORDINALITY columns
 * @param kind     the column kind (ordinality / value / exists)
 */
case class JsonTableColumn(
    name: String,
    dataType: DataType,
    path: Option[String],
    kind: JsonTableColumnKind) extends JsonTableColumnDefinition

/**
 * A `NESTED [PATH] path COLUMNS (...)` entry. `path` is relative to a row of the enclosing COLUMNS
 * clause and selects the rows of `columns`, as the row path does for the top-level clause.
 */
case class JsonTableNestedColumns(path: String, columns: Seq[JsonTableColumnDefinition])
  extends JsonTableColumnDefinition

/**
 * Behavior when the JSON input is malformed.
 */
sealed trait JsonTableErrorMode
object JsonTableErrorMode {
  /** Produce no rows on malformed input (the SQL-standard default). */
  case object NullOnError extends JsonTableErrorMode
  /** Raise an error on malformed input. */
  case object ErrorOnError extends JsonTableErrorMode
}

// scalastyle:off line.size.limit
/**
 * The SQL:2016 `JSON_TABLE` table-valued function. Shreds a JSON document into a relational table:
 * the `rowPath` selects a sequence of row items and each [[JsonTableColumn]] projects a value out
 * of each item. Implemented as a [[Generator]] so it plugs into the existing, well-tested
 * [[org.apache.spark.sql.catalyst.plans.logical.Generate]] operator; no new execution operator is
 * introduced.
 *
 * A [[JsonTableNestedColumns]] (`NESTED PATH`) expands a nested array within each row into more
 * rows, following the standard's default plan, as Oracle, MySQL and PostgreSQL do: a row is
 * joined with the rows of its nested paths by an outer join (it is kept, with NULL nested columns,
 * when no nested path has a row), and sibling nested paths are combined by a union (their rows
 * follow one another, each with NULL columns for the other siblings, rather than multiplying).
 * Row-source and value extraction use the token-aware [[JsonTableEvaluator]], which (unlike
 * `get_json_object`) distinguishes a missing path from a JSON `null` value; type coercion reuses
 * [[Cast]].
 *
 * {{{
 *   SELECT t.* FROM json_table(
 *     '{"items":[{"id":1,"n":"a"},{"id":2,"n":"b"}]}',
 *     '$.items[*]'
 *     COLUMNS (seq FOR ORDINALITY, id INT PATH '$.id', name STRING PATH '$.n')
 *   ) AS t;
 * }}}
 */
// scalastyle:on line.size.limit
case class JsonTable(
    child: Expression,
    rowPath: String,
    columns: Seq[JsonTableColumnDefinition],
    errorMode: JsonTableErrorMode,
    timeZoneId: Option[String] = None,
    // Captured at plan-construction time so column casts do not change behavior if the session's
    // ANSI mode is flipped between building the plan and executing it (matching `Cast`, which
    // fixes its eval mode when the expression is constructed).
    ansiEnabled: Boolean = SQLConf.get.ansiEnabled,
    // Captured likewise, as it changes the rows: whether a nested `[*]` over a non-array reads it
    // as one row (see `spark.sql.json.jsonTable.nestedPathWrapsNonArray`).
    nestedPathWrapsNonArray: Boolean = SQLConf.get.jsonTableNestedPathWrapsNonArray)
  extends UnaryExpression
  with Generator
  with TimeZoneAwareExpression
  with CodegenFallback
  with ImplicitCastInputTypes
  with QueryErrorsBase {

  // Declared via ImplicitCastInputTypes so the analyzer coerces the JSON input to STRING. In
  // particular an untyped SQL NULL (NullType) is cast to STRING rather than rejected, so
  // `JSON_TABLE(NULL, ...)` reaches the runtime and applies the NULL ON ERROR behavior.
  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeWithCollation(supportsTrimCollation = true))

  // The output columns, numbered in this order by `rootLevel`.
  @transient private lazy val outputColumns: Seq[JsonTableColumn] =
    JsonTableColumnDefinition.flatten(columns)

  // A top-level ORDINALITY column always holds a counter. A nested one is NULL on a row that its
  // nested path does not produce, and value/EXISTS columns may always be null.
  override def elementSchema: StructType = {
    val fields = Array.newBuilder[StructField]
    JsonTableColumnDefinition.foreachColumn(columns) { (c, nested) =>
      fields += StructField(c.name, c.dataType,
        nullable = nested || c.kind != JsonTableColumnKind.Ordinality)
    }
    StructType(fields.result())
  }

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override def checkInputDataTypes(): TypeCheckResult = {
    // First the standard input-type check (STRING for the JSON input, with NULL coerced).
    val inputCheck = super.checkInputDataTypes()
    if (inputCheck.isFailure) {
      inputCheck
    } else {
      // Validate the row path, and every column and nested path in declaration order. A column
      // path is valid iff it parses and is free of wildcards; the row path and nested paths may
      // also end in a single `[*]` (see `parseRowSource`).
      def invalidPath(definitions: Seq[JsonTableColumnDefinition]): Option[(String, String)] =
        definitions.iterator.map {
          case JsonTableColumn(name, _, Some(path), _) =>
            // Valid column path: parses and is wildcard-free, i.e. hasWildcard == Some(false).
            if (JsonPathParser.hasWildcard(path).contains(false)) None
            else Some((s"column '$name'", path))
          case JsonTableNestedColumns(path, nestedColumns) =>
            if (parseRowSource(path).isEmpty) Some(("nested path", path))
            else invalidPath(nestedColumns)
          case _ =>
            None
        }.collectFirst { case Some(invalid) => invalid }
      val invalid =
        if (parseRowSource(rowPath).isEmpty) Some(("row path", rowPath)) else invalidPath(columns)
      invalid match {
        case Some((location, path)) =>
          DataTypeMismatch(
            errorSubClass = "INVALID_JSON_TABLE_PATH",
            messageParameters = Map("location" -> location, "path" -> toSQLValue(path)))
        case None =>
          // Every value/EXISTS column is produced by casting from a source type (StringType for
          // value columns, BooleanType for EXISTS columns) to the declared column type. Reject a
          // non-castable declared type (e.g. a value column declared STRUCT/ARRAY/MAP) here rather
          // than failing at runtime. Ordinality columns are always LongType and need no check.
          // The castability rules differ between ANSI and non-ANSI mode (e.g. BOOLEAN -> TIMESTAMP
          // is allowed by non-ANSI casts but not ANSI casts), so this must use the same eval mode
          // as the actual per-column `Cast` built in `columnCasts`.
          def sourceType(c: JsonTableColumn): Option[DataType] = c.kind match {
            case JsonTableColumnKind.Value => Some(StringType)
            case JsonTableColumnKind.Exists => Some(BooleanType)
            case JsonTableColumnKind.Ordinality => None
          }
          def castable(src: DataType, target: DataType): Boolean =
            if (ansiEnabled) Cast.canAnsiCast(src, target) else Cast.canCast(src, target)
          outputColumns.iterator.flatMap(c => sourceType(c).map((c, _)))
            .collectFirst { case (c, src) if !castable(src, c.dataType) => (c, src) } match {
            case Some((c, srcType)) =>
              DataTypeMismatch(
                errorSubClass = "CAST_WITHOUT_SUGGESTION",
                messageParameters = Map(
                  "srcType" -> toSQLType(srcType),
                  "targetType" -> toSQLType(c.dataType)))
            case None =>
              TypeCheckResult.TypeCheckSuccess
          }
      }
    }
  }

  /**
   * Parses the row path or a nested path into its container path and whether it ends in `[*]`,
   * or returns None if the path does not parse or has any other wildcard. Splitting on the parsed
   * instruction list (rather than the raw string) is whitespace-insensitive and unambiguous.
   */
  private def parseRowSource(path: String): Option[(Seq[PathInstruction], Boolean)] =
    JsonPathParser.parse(path).map {
      case init :+ PathInstruction.Subscript :+ PathInstruction.Wildcard => (init, true)
      case other => (other, false)
    }.filterNot(_._1.contains(PathInstruction.Wildcard))

  // `checkInputDataTypes` guarantees the row path is valid at this point.
  @transient private lazy val rowEvaluator: JsonTableEvaluator = {
    val (containerInstructions, explodeRoot) = parseRowSource(rowPath).getOrElse((Nil, false))
    JsonTableEvaluator(containerInstructions, explodeRoot)
  }

  // Column kinds snapshotted into an array, like `columnCasts`: `outputColumns` may be a `List`,
  // so indexing it per row would make each row O(n^2) in the column count.
  @transient private lazy val columnKinds: Array[JsonTableColumnKind] =
    outputColumns.map(_.kind).toArray

  // The COLUMNS clauses as levels, built once so that each row's columns and nested paths are
  // resolved in a single traversal. Ordinality columns have no path and are left out of the trie
  // (their empty path must not be confused with a root path `$`, which reads the whole row), and
  // EXISTS columns only need to know whether their path matches.
  @transient private lazy val rootLevel: JsonTableLevel = {
    var nextColumn = 0
    def build(definitions: Seq[JsonTableColumnDefinition]): JsonTableLevel = {
      val columnIndexes = Array.newBuilder[Int]
      val paths = Array.newBuilder[Seq[PathInstruction]]
      val include = Array.newBuilder[Boolean]
      val needsValue = Array.newBuilder[Boolean]
      val nestedPaths = Array.newBuilder[Seq[PathInstruction]]
      val nested = Array.newBuilder[JsonTableNestedPath]
      definitions.foreach {
        case c: JsonTableColumn =>
          columnIndexes += nextColumn
          nextColumn += 1
          paths += c.path.flatMap(JsonPathParser.parse).getOrElse(Nil)
          include += c.kind != JsonTableColumnKind.Ordinality
          needsValue += c.kind == JsonTableColumnKind.Value
        case n: JsonTableNestedColumns =>
          val (container, explode) = parseRowSource(n.path).getOrElse((Nil, false))
          nestedPaths += container
          nested += new JsonTableNestedPath(explode, nestedPathWrapsNonArray, build(n.columns))
      }
      val trie = rowEvaluator.buildPathTrie(
        paths.result(), include.result(), needsValue.result(), nestedPaths.result())
      new JsonTableLevel(trie, columnIndexes.result(), nested.result())
    }
    build(columns)
  }

  // One reusable Cast per non-ordinality column, evaluated against a single-slot mutable input
  // row. Building the Cast once (over a BoundReference) avoids allocating an expression tree per
  // row/column on the hot path. The source type is BooleanType for EXISTS, StringType otherwise.
  @transient private lazy val columnCasts: Array[Expression] = {
    val evalMode = EvalMode.fromBoolean(ansiEnabled)
    outputColumns.map { c =>
      c.kind match {
        case JsonTableColumnKind.Ordinality => null
        case JsonTableColumnKind.Exists =>
          Cast(BoundReference(0, BooleanType, nullable = false), c.dataType, timeZoneId, evalMode)
        case JsonTableColumnKind.Value =>
          Cast(BoundReference(0, StringType, nullable = true), c.dataType, timeZoneId, evalMode)
      }
    }.toArray
  }

  // Reusable single-slot input row for the per-column casts above.
  @transient private lazy val castInput: GenericInternalRow = new GenericInternalRow(1)

  private def castColumn(i: Int, value: Any): Any = {
    castInput.update(0, value)
    columnCasts(i).eval(castInput)
  }

  // Writes the columns of `row`, a row of `level`, into `values` at their output indexes.
  // `ordinal` is the row's 1-based position among the rows of its level for one parent row.
  private def fillColumns(
      level: JsonTableLevel,
      row: JsonTableRow,
      ordinal: Long,
      values: Array[Any]): Unit = {
    var slot = 0
    while (slot < level.columns.length) {
      val i = level.columns(slot)
      values(i) = columnKinds(i) match {
        case JsonTableColumnKind.Ordinality =>
          ordinal
        case JsonTableColumnKind.Exists =>
          // Present (including an explicit JSON null) counts as existing; only Missing is false.
          castColumn(i, row.values(slot) != JsonPathResult.Missing)
        case JsonTableColumnKind.Value =>
          row.values(slot) match {
            // `text` already holds a string's content (e.g. `hi` for `"hi"`); cast it to the
            // declared type.
            case JsonPathResult.Found(text) => castColumn(i, text)
            // A missing path and an explicit JSON null both yield SQL NULL for a value column.
            case _ => null
          }
      }
      slot += 1
    }
  }

  // Sets the columns of `level` back to NULL. Those of its nested paths are already NULL: each was
  // cleared when its rows were done.
  private def clearColumns(level: JsonTableLevel, values: Array[Any]): Unit = {
    var slot = 0
    while (slot < level.columns.length) {
      values(level.columns(slot)) = null
      slot += 1
    }
  }

  /**
   * The output rows of `row`, a top-level row, cast as they are pulled. A row is joined with the
   * rows of each of its nested paths in turn, with NULL columns for the other nested paths
   * (union), or is output alone with NULL nested columns if no nested path has a row (outer join).
   */
  private class NestedRowIterator(row: JsonTableRow, ordinal: Long)
    extends Iterator[InternalRow] {

    // A row being expanded: `k` is the nested path being read, `j` the number of its rows read.
    private class Frame(val level: JsonTableLevel, val row: JsonTableRow) {
      var k = 0
      var j = 0
      var hasNestedRows = false
    }

    private val values = new Array[Any](columnKinds.length)
    // The rows being expanded, innermost first.
    private var stack: List[Frame] = Nil
    private var started = false
    private var pending: InternalRow = _

    private def enter(level: JsonTableLevel, row: JsonTableRow, ordinal: Long): Unit = {
      fillColumns(level, row, ordinal, values)
      stack = new Frame(level, row) :: stack
    }

    // The next output row, or null if there is none.
    private def advance(): InternalRow = {
      if (!started) {
        started = true
        enter(rootLevel, row, ordinal)
      }
      while (stack.nonEmpty) {
        val frame = stack.head
        if (frame.k < frame.level.nested.length) {
          val nestedRows = frame.row.nested(frame.k)
          val nestedLevel = frame.level.nested(frame.k).level
          if (nestedRows != null && frame.j < nestedRows.length) {
            frame.hasNestedRows = true
            frame.j += 1
            enter(nestedLevel, nestedRows(frame.j - 1), frame.j)
          } else {
            if (nestedRows != null) clearColumns(nestedLevel, values)
            frame.k += 1
            frame.j = 0
          }
        } else {
          stack = stack.tail
          if (!frame.hasNestedRows) return new GenericInternalRow(values.clone())
        }
      }
      null
    }

    override def hasNext: Boolean = {
      if (pending == null) pending = advance()
      pending != null
    }

    override def next(): InternalRow = {
      if (!hasNext) throw new NoSuchElementException
      val result = pending
      pending = null
      result
    }
  }

  // Read where the rows are produced, so it does not change the resolved plan. Besides how much of
  // a document is held in memory, it can change the result when the row path ends in `[*]`: a value
  // that Jackson rejects only when reading it, not when skipping it, such as a string over its
  // length limit, follows ON ERROR when this is off, but fails the query when its row is pulled
  // when this is on.
  @transient private lazy val streamRows: Boolean = SQLConf.get.jsonTableStreamRows

  override def eval(input: InternalRow): IterableOnce[InternalRow] = {
    val json = child.eval(input).asInstanceOf[UTF8String]
    val resolved = if (streamRows) {
      rowEvaluator.streamRows(json, rootLevel)
    } else {
      rowEvaluator.evaluateRows(json, rootLevel)
    }
    resolved match {
      case Some(rows) =>
        // A manual Long counter for FOR ORDINALITY: `zipWithIndex` is Int-based and would wrap
        // past Int.MaxValue for a very large array, whereas ordinality is a BIGINT. Columns are
        // cast as rows are pulled, so a downstream LIMIT does not cast the rows it never reads.
        var ordinal = 0L
        if (rootLevel.nested.isEmpty) {
          // Without nested paths, each row is one output row and needs no expansion state.
          rows.map { row =>
            ordinal += 1L
            val values = new Array[Any](columnKinds.length)
            fillColumns(rootLevel, row, ordinal, values)
            new GenericInternalRow(values): InternalRow
          }
        } else {
          rows.flatMap { row =>
            ordinal += 1L
            new NestedRowIterator(row, ordinal)
          }
        }
      case None =>
        // `errorMode` governs the row-source JSON only (null / malformed input, or `[*]` over a
        // non-array). Per-column value extraction follows normal `Cast` semantics: a bad cast is
        // NULL in non-ANSI mode and raises in ANSI mode, independent of ON ERROR.
        errorMode match {
          case JsonTableErrorMode.NullOnError => Iterator.empty
          case JsonTableErrorMode.ErrorOnError =>
            throw QueryExecutionErrors.malformedRecordsDetectedInRecordParsingError(
              if (json == null) "null" else json.toString,
              SparkException.internalError("JSON_TABLE encountered malformed JSON input."))
        }
    }
  }

  override def prettyName: String = "json_table"

  // The default `Expression.sql` renders only children, i.e. `json_table(<json_expr>)`, dropping
  // the row path, columns, and ON ERROR mode. Render the full `JSON_TABLE(...)` syntax so
  // analysis/type-check diagnostics (e.g. INVALID_JSON_TABLE_PATH) point at the whole invocation.
  override def sql: String = {
    // One builder for all levels, so a nested clause's text is not copied once per enclosing one.
    val sb = new StringBuilder
    def appendColumns(definitions: Seq[JsonTableColumnDefinition]): Unit = {
      sb ++= "COLUMNS ("
      var first = true
      definitions.foreach { definition =>
        if (!first) sb ++= ", "
        first = false
        definition match {
          case c: JsonTableColumn =>
            sb ++= c.name
            c.kind match {
              case JsonTableColumnKind.Ordinality => sb ++= " FOR ORDINALITY"
              case JsonTableColumnKind.Exists => sb ++= " " ++= c.dataType.sql ++= " EXISTS"
              case JsonTableColumnKind.Value => sb ++= " " ++= c.dataType.sql
            }
            c.path.foreach(p => sb ++= " PATH '" ++= p ++= "'")
          case n: JsonTableNestedColumns =>
            sb ++= "NESTED PATH '" ++= n.path ++= "' "
            appendColumns(n.columns)
        }
      }
      sb ++= ")"
    }
    sb ++= "JSON_TABLE(" ++= child.sql ++= ", '" ++= rowPath ++= "' "
    appendColumns(columns)
    sb ++= (errorMode match {
      case JsonTableErrorMode.NullOnError => " NULL ON ERROR)"
      case JsonTableErrorMode.ErrorOnError => " ERROR ON ERROR)"
    })
    sb.toString
  }

  override protected def withNewChildInternal(newChild: Expression): JsonTable =
    copy(child = newChild)
}

/**
 * A SQL/JSON built-in whose clause-free call can route through function resolution, letting a
 * same-named routine on the SQL PATH shadow it. So when `sql` renders an otherwise clause-free
 * form, it appends the default clause to keep the reparse bound to this built-in. `sqlString`'s
 * `forceBuiltinOwnership` gates that clause (true for `sql`, false for the never-reparsed pretty
 * form) and `renderChild` renders each child.
 */
trait RoutedSqlJsonExpression extends Expression {
  private[sql] def sqlString(
      forceBuiltinOwnership: Boolean,
      renderChild: Expression => String): String
}

/**
 * Behavior of `JSON_VALUE`'s `ON EMPTY` / `ON ERROR` clause: what to produce when the path matches
 * nothing, or when the input/extraction fails.
 */
sealed trait JsonValueBehavior
object JsonValueBehavior {
  /** Produce SQL NULL (the SQL-standard default for both ON EMPTY and ON ERROR). */
  case object Null extends JsonValueBehavior
  /** Raise an error. */
  case object Error extends JsonValueBehavior
  /** Produce the value of a `DEFAULT` expression, cast to the RETURNING type. */
  case object Default extends JsonValueBehavior
}

// scalastyle:off line.size.limit
/**
 * The SQL:2016 `JSON_VALUE` scalar function (feature T821): extracts a single scalar located by a
 * SQL/JSON `path` from a JSON input, casts it to the `RETURNING` type (default STRING), and applies
 * the `ON EMPTY` / `ON ERROR` behavior when the path matches nothing or the extraction/cast fails:
 *
 *   - missing path                       -> ON EMPTY behavior
 *   - explicit JSON `null`                -> SQL NULL
 *   - non-scalar (object/array) match     -> ON ERROR behavior
 *   - malformed / non-single-value input  -> ON ERROR behavior
 *   - scalar match, cast fails            -> ON ERROR behavior
 *   - scalar match, cast succeeds         -> the cast value
 *
 * Both clauses default to NULL per the standard. A `null` JSON input yields SQL NULL directly, not
 * the ON EMPTY/ERROR path.
 *
 * `emptyDefault` / `errorDefault` hold the `DEFAULT <expr>` expressions, present only for the
 * corresponding `Default` behavior. The child list is variable (0-2 defaults), so this extends
 * `Expression` directly rather than `UnaryExpression`.
 *
 * {{{
 *   JSON_VALUE('{"id":7}', '$.id' RETURNING INT)                    -- 7
 *   JSON_VALUE('{"id":7}', '$.missing' DEFAULT -1 ON EMPTY)          -- -1
 *   JSON_VALUE('{"a":{}}', '$.a' ERROR ON ERROR)                     -- raises (non-scalar)
 * }}}
 */
// scalastyle:on line.size.limit

case class JsonValue(
    child: Expression,
    path: String,
    returning: DataType,
    onEmpty: JsonValueBehavior,
    onError: JsonValueBehavior,
    emptyDefault: Option[Expression],
    errorDefault: Option[Expression],
    timeZoneId: Option[String] = None,
    ansiEnabled: Boolean = SQLConf.get.ansiEnabled)
  extends Expression
  with TimeZoneAwareExpression
  with CodegenFallback
  with ExpectsInputTypes
  with QueryErrorsBase
  with RoutedSqlJsonExpression {

  override def nullable: Boolean = true

  // Reuses the mutable `castInput` row across rows (see `castScalar`), so it holds evaluation
  // state. Interpreted execution must fresh-copy the expression before use, or a shared instance
  // could cast another concurrent evaluation's value; matches the neighboring JSON expressions.
  override def stateful: Boolean = true

  // Children: the JSON input first, then whichever DEFAULT expressions are present. The two
  // defaults are resolved/coerced through the normal child machinery; their cast to `returning`
  // happens at eval time via `emptyDefaultCast` / `errorDefaultCast`.
  override def children: Seq[Expression] =
    child +: (emptyDefault.toSeq ++ errorDefault.toSeq)

  // One entry per child: the JSON input must be STRING; the DEFAULT children accept anything (they
  // are cast to `returning` explicitly at eval). One entry per child is required because the
  // coercion rule zips `children` against `inputTypes` and rebuilds via `withNewChildren`; a
  // shorter list would truncate the zip and pass the wrong child count.
  override def inputTypes: Seq[AbstractDataType] =
    StringTypeWithCollation(supportsTrimCollation = true) +:
      children.tail.map(_ => AnyDataType)

  override def dataType: DataType = returning

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override def checkInputDataTypes(): TypeCheckResult = {
    val inputCheck = super.checkInputDataTypes()
    if (inputCheck.isFailure) {
      inputCheck
    } else if (!JsonPathParser.hasWildcard(path).contains(false)) {
      // The path must parse and be wildcard-free (JSON_VALUE returns a single scalar). The
      // `INVALID_JSON_PATH` message is shared with `JSON_EXISTS`, which does accept wildcards, so
      // it must stay generic -- do not re-add wildcard-specific wording here.
      DataTypeMismatch(
        errorSubClass = "INVALID_JSON_PATH",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName), "path" -> toSQLValue(path)))
    } else if (!JsonValue.isValidReturningType(returning)) {
      // RETURNING is restricted to scalar (atomic) types per ANSI 9075-2 6.28.
      DataTypeMismatch(
        errorSubClass = "INVALID_JSON_SCALAR_RETURNING_TYPE",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName), "returningType" -> toSQLType(returning)))
    } else {
      // Each DEFAULT expression is cast to the RETURNING type at eval time (see
      // `emptyDefaultCast` / `errorDefaultCast`). Those casts are not analyzed children, so an
      // uncastable default (e.g. `DEFAULT array(1)` with `RETURNING INT`) would otherwise slip
      // past analysis and fail late only when its branch is taken. Surface the cast's own type
      // check here so it is rejected up front with the standard CAST_* message.
      (emptyDefaultCast ++ errorDefaultCast)
        .map(_.checkInputDataTypes())
        .find(_.isFailure)
        .getOrElse(TypeCheckResult.TypeCheckSuccess)
    }
  }

  // Eval mode for the user-provided DEFAULT expression casts: follows the session ANSI setting like
  // any ordinary value cast. The extracted-scalar cast is separate (see `valueCast`).
  @transient private lazy val defaultEvalMode = EvalMode.fromBoolean(ansiEnabled)

  // Path parsed once (the grammar makes it a string literal). `checkInputDataTypes` guarantees it
  // parses and is wildcard-free, so the evaluator is only built for a valid path.
  @transient private lazy val evaluator: JsonTableEvaluator =
    JsonTableEvaluator(JsonPathParser.parse(path).getOrElse(Nil), explodeRoot = false)

  // Cast from the extracted scalar's STRING form to the RETURNING type, built once over a reused
  // input slot to avoid per-row allocation. Always an ANSI (throwing) cast, independent of the
  // session's ANSI setting, so a failed conversion always routes to ON ERROR (see `eval`) rather
  // than being silently turned into NULL by a non-ANSI session.
  @transient private lazy val valueCast: Expression =
    Cast(BoundReference(0, StringType, nullable = true), returning, timeZoneId, EvalMode.ANSI)
  @transient private lazy val castInput: GenericInternalRow = new GenericInternalRow(1)

  // Casts for the DEFAULT expressions to the RETURNING type (only built when present).
  @transient private lazy val emptyDefaultCast: Option[Expression] =
    emptyDefault.map(e => Cast(e, returning, timeZoneId, defaultEvalMode))
  @transient private lazy val errorDefaultCast: Option[Expression] =
    errorDefault.map(e => Cast(e, returning, timeZoneId, defaultEvalMode))

  private def castScalar(text: UTF8String): Any = {
    castInput.update(0, text)
    valueCast.eval(castInput)
  }

  // Handle the ON EMPTY case per the configured behavior.
  private def onEmptyResult(input: InternalRow): Any = onEmpty match {
    case JsonValueBehavior.Null => null
    case JsonValueBehavior.Default => emptyDefaultCast.get.eval(input)
    case JsonValueBehavior.Error =>
      throw QueryExecutionErrors.jsonValueOnEmptyError(prettyName, path, cause = null)
  }

  // Handle the ON ERROR case per the configured behavior. `cause` (if any) is attached for context.
  private def onErrorResult(input: InternalRow, cause: Throwable): Any = onError match {
    case JsonValueBehavior.Null => null
    case JsonValueBehavior.Default => errorDefaultCast.get.eval(input)
    case JsonValueBehavior.Error =>
      throw QueryExecutionErrors.jsonValueOnErrorError(prettyName, path, cause)
  }

  override def eval(input: InternalRow): Any = {
    val json = child.eval(input).asInstanceOf[UTF8String]
    // NULL input propagates to NULL (not ON EMPTY / ON ERROR), matching ANSI and the other engines.
    if (json == null) return null
    evaluator.lookup(json) match {
      // Malformed / non-single-value input.
      case None => onErrorResult(input, cause = null)
      // Path matched nothing.
      case Some(JsonValueLookup.Missing) => onEmptyResult(input)
      // Matched an explicit JSON null: a present, scalar null value -> SQL NULL.
      case Some(JsonValueLookup.NullValue) => null
      // Matched an object or array: not a scalar -> ON ERROR.
      case Some(JsonValueLookup.NonScalar) => onErrorResult(input, cause = null)
      case Some(JsonValueLookup.Scalar(text)) =>
        // `valueCast` throws on a failed conversion, which routes to ON ERROR.
        try castScalar(text) catch { case e: Exception => onErrorResult(input, e) }
    }
  }

  override def prettyName: String = "json_value"

  override def sql: String = sqlString(forceBuiltinOwnership = true, _.sql)

  // See [[RoutedSqlJsonExpression]] for `forceBuiltinOwnership` and `renderChild`.
  private[sql] def sqlString(
      forceBuiltinOwnership: Boolean,
      renderChild: Expression => String): String = {
    // Reference identity, not value equality: an explicitly collated `RETURNING STRING COLLATE
    // UTF8_BINARY` is a distinct instance that compares `==` to the companion, so `==` would drop
    // it. Only the companion (by reference) renders nothing -- reached by omission and by a plain
    // `RETURNING STRING` (see `DataTypeAstBuilder`). Matches `JsonQuery.sql` / `JsonArray.sql`,
    // keeping a nested `JSON_VALUE` faithful when a JSON constructor renders it.
    val returningSQL = if (returning.eq(StringType)) "" else s" RETURNING ${returning.sql}"
    def behaviorSQL(b: JsonValueBehavior, default: Option[Expression]): String = b match {
      case JsonValueBehavior.Null => "NULL"
      case JsonValueBehavior.Error => "ERROR"
      case JsonValueBehavior.Default => s"DEFAULT ${renderChild(default.get)}"
    }
    val emptySQL = if (onEmpty == JsonValueBehavior.Null) ""
      else s" ${behaviorSQL(onEmpty, emptyDefault)} ON EMPTY"
    val errorSQL = if (onError == JsonValueBehavior.Null) ""
      else s" ${behaviorSQL(onError, errorDefault)} ON ERROR"
    // Render the path as a properly escaped string literal so bracket-quoted paths such as
    // `$['a']` (and any path containing a quote or backslash) round-trip as valid SQL.
    val pathSQL = Literal(UTF8String.fromString(path), StringType).sql
    // Append the default `RETURNING STRING` when the render is otherwise clause-free.
    val ownershipClause =
      if (forceBuiltinOwnership && returningSQL.isEmpty && emptySQL.isEmpty && errorSQL.isEmpty) {
        " RETURNING STRING"
      } else ""
    s"JSON_VALUE(${renderChild(child)}, $pathSQL$returningSQL$emptySQL$errorSQL$ownershipClause)"
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): JsonValue = {
    // Rebuild the child list in the same order `children` produced it: json, then the present
    // defaults. `copy(child = ...)` alone would drop coercion applied to the DEFAULT children.
    var i = 1
    val newEmpty = emptyDefault.map { _ => val e = newChildren(i); i += 1; e }
    val newError = errorDefault.map { _ => val e = newChildren(i); i += 1; e }
    copy(child = newChildren(0), emptyDefault = newEmpty, errorDefault = newError)
  }
}

object JsonValue {
  /**
   * ANSI (9075-2 6.28) restricts JSON_VALUE RETURNING to predefined scalar types: string, numeric,
   * boolean, and datetime. We allow exactly those families. Note this deliberately excludes VARIANT
   * (a Spark extension, deferred per the design's open question) and BINARY, even though both are
   * `AtomicType`s -- so an `AtomicType` check is not sufficient. STRUCT/ARRAY/MAP are excluded as
   * non-atomic. CHAR/VARCHAR are normalized to STRING by the parser before reaching here.
   */
  def isValidReturningType(dt: DataType): Boolean = dt match {
    case _: StringType => true
    case _: NumericType => true
    case BooleanType => true
    case _: DatetimeType => true
    case _ => false
  }
}

/**
 * Behavior of `JSON_EXISTS`'s `ON ERROR` clause: the value produced when the input is not a single
 * well-formed JSON value (malformed / trailing garbage). `Unknown` is a BOOLEAN NULL.
 */
sealed trait JsonExistsBehavior
object JsonExistsBehavior {
  case object True extends JsonExistsBehavior
  case object False extends JsonExistsBehavior
  case object Unknown extends JsonExistsBehavior
  case object Error extends JsonExistsBehavior
}

/**
 * The SQL:2016 `JSON_EXISTS` predicate (feature T821): returns whether a SQL/JSON `path` matches at
 * least one item in a JSON input.
 *
 *   - path matches (including an explicit JSON `null`) -> true
 *   - path matches nothing                              -> false
 *   - malformed / non-single-value input                -> ON ERROR behavior (default FALSE)
 *   - SQL NULL input                                     -> SQL NULL (Unknown, per 9075-2 8.23)
 *
 * This distinguishes "present but null" from "absent" (unlike `get_json_object(...) IS NOT NULL`).
 * The `ON ERROR` clause chooses TRUE / FALSE / UNKNOWN (a BOOLEAN NULL) / ERROR; it defaults to
 * FALSE ON ERROR.
 *
 * Paths are evaluated in SQL/JSON lax mode (matching Oracle / PostgreSQL): wildcards are supported
 * and arrays are auto-wrapped/unwrapped, while a structural mismatch is a non-match, not an error.
 *
 * {{{
 *   JSON_EXISTS('{"a":{"b":1}}', '$.a.b')            -- true
 *   JSON_EXISTS('{"a":null}', '$.a')                 -- true  (present, value is null)
 *   JSON_EXISTS('{"a":1}', '$.b')                    -- false (absent)
 *   JSON_EXISTS('{"a":[1,2]}', '$.a[*]')             -- true  (array has elements)
 *   JSON_EXISTS('not json', '$.a' TRUE ON ERROR)     -- true
 * }}}
 */
case class JsonExists(
    child: Expression,
    path: String,
    onError: JsonExistsBehavior)
  extends UnaryExpression
  with CodegenFallback
  with ExpectsInputTypes
  with QueryErrorsBase
  with RoutedSqlJsonExpression {

  // The result is NULL only when the input is SQL NULL, or when `UNKNOWN ON ERROR` turns malformed
  // input into a BOOLEAN NULL. With a non-nullable input and any other ON ERROR behavior the result
  // is always a concrete boolean, which lets the optimizer treat e.g. a WHERE predicate as such.
  override def nullable: Boolean =
    child.nullable || onError == JsonExistsBehavior.Unknown

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeWithCollation(supportsTrimCollation = true))

  override def dataType: DataType = BooleanType

  // The path is a constant (the grammar makes it a string literal), so it is parsed once and shared
  // by `checkInputDataTypes` and `evaluator` rather than reparsed. `None` means it did not parse.
  @transient private lazy val parsedPath: Option[Seq[PathInstruction]] = JsonPathParser.parse(path)

  override def checkInputDataTypes(): TypeCheckResult = {
    val inputCheck = super.checkInputDataTypes()
    if (inputCheck.isFailure) {
      inputCheck
    } else if (parsedPath.isDefined) {
      // A valid SQL/JSON path. Wildcards are allowed and evaluated in lax mode at runtime.
      TypeCheckResult.TypeCheckSuccess
    } else {
      // The path is not a valid SQL/JSON path. `JSON_EXISTS` reaches this branch only for a
      // syntactically malformed path -- wildcards parse and are accepted above. The shared
      // `INVALID_JSON_PATH` error is also raised by `JSON_VALUE` (which additionally rejects
      // wildcards, as it returns a single scalar); its message is worded generically for both.
      DataTypeMismatch(
        errorSubClass = "INVALID_JSON_PATH",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName), "path" -> toSQLValue(path)))
    }
  }

  // `checkInputDataTypes` guarantees the path parses before this is forced; `Nil` is an unreachable
  // fallback that would match the document root.
  @transient private lazy val evaluator: JsonTableEvaluator =
    JsonTableEvaluator(parsedPath.getOrElse(Nil), explodeRoot = false)

  private def onErrorResult(): Any = onError match {
    case JsonExistsBehavior.True => true
    case JsonExistsBehavior.False => false
    case JsonExistsBehavior.Unknown => null
    case JsonExistsBehavior.Error =>
      throw QueryExecutionErrors.jsonExistsOnError(prettyName, path)
  }

  override def eval(input: InternalRow): Any = {
    val json = child.eval(input).asInstanceOf[UTF8String]
    // SQL NULL input yields Unknown (BOOLEAN NULL), not the ON ERROR path, per 9075-2 8.23.
    if (json == null) return null
    evaluator.pathExists(json) match {
      case Some(exists) => exists
      case None => onErrorResult() // malformed / non-single-value input
    }
  }

  override def prettyName: String = "json_exists"

  override def sql: String = sqlString(forceBuiltinOwnership = true, _.sql)

  // See [[RoutedSqlJsonExpression]] for `forceBuiltinOwnership` and `renderChild`.
  private[sql] def sqlString(
      forceBuiltinOwnership: Boolean,
      renderChild: Expression => String): String = {
    val errorSQL = onError match {
      case JsonExistsBehavior.False => "" // the default
      case JsonExistsBehavior.True => " TRUE ON ERROR"
      case JsonExistsBehavior.Unknown => " UNKNOWN ON ERROR"
      case JsonExistsBehavior.Error => " ERROR ON ERROR"
    }
    // Append the default `FALSE ON ERROR` when the render is otherwise clause-free.
    val ownershipClause = if (forceBuiltinOwnership && errorSQL.isEmpty) " FALSE ON ERROR" else ""
    s"JSON_EXISTS(${renderChild(child)}, ${toSQLValue(path)}$errorSQL$ownershipClause)"
  }

  override protected def withNewChildInternal(newChild: Expression): JsonExists =
    copy(child = newChild)
}

/**
 * Behavior of `JSON_QUERY`'s `ON EMPTY` / `ON ERROR` clause: what to produce when the path matches
 * nothing (`ON EMPTY`) or the input is not valid JSON (`ON ERROR`).
 */
sealed trait JsonQueryBehavior
object JsonQueryBehavior {
  /** Produce SQL NULL (the SQL-standard default for both clauses). */
  case object Null extends JsonQueryBehavior
  /** Raise an error. */
  case object Error extends JsonQueryBehavior
  /** Produce an empty JSON array `[]`. */
  case object EmptyArray extends JsonQueryBehavior
  /** Produce an empty JSON object `{}`. */
  case object EmptyObject extends JsonQueryBehavior
}

/**
 * The array-wrapper behavior of `JSON_QUERY` (SQL:2016 `... ARRAY WRAPPER`). This implementation
 * resolves a single value per path (wildcard-free paths only), so a wrapper wraps that value in a
 * one-element array:
 *   - `Without` (default): return the value unwrapped;
 *   - `Unconditional` (`WITH [UNCONDITIONAL] ARRAY WRAPPER`): always wrap;
 *   - `Conditional` (`WITH CONDITIONAL ARRAY WRAPPER`): wrap only a scalar; leave an object or
 *     array as is.
 */
sealed trait JsonQueryWrapper
object JsonQueryWrapper {
  case object Without extends JsonQueryWrapper
  case object Conditional extends JsonQueryWrapper
  case object Unconditional extends JsonQueryWrapper
}

/** The quotes behavior of `JSON_QUERY`: `KEEP QUOTES` (default) or `OMIT QUOTES`. */
sealed trait JsonQueryQuotes
object JsonQueryQuotes {
  case object Keep extends JsonQueryQuotes
  case object Omit extends JsonQueryQuotes
}

// scalastyle:off line.size.limit
/**
 * The SQL:2016 `JSON_QUERY` function (feature T828): extracts the JSON value located by `path` from
 * a JSON input and returns it as JSON text (STRING):
 *
 *   - missing path                        -> ON EMPTY behavior
 *   - malformed / non-single-value input  -> ON ERROR behavior
 *   - matched object / array / scalar     -> its serialized JSON text, after applying the array
 *                                            wrapper and quotes clauses
 *
 * A matched scalar (including a JSON `null`) is not an error under the default `WITHOUT ARRAY
 * WRAPPER`; it is emitted as JSON text (`JSON_QUERY('{"id":7}', '$.id')` -> `7`). `OMIT QUOTES`
 * strips the surrounding quotes from a scalar string result (and cannot be combined with a wrapper).
 * Both `ON EMPTY` and `ON ERROR` default to NULL per the standard, and a `null` JSON input yields
 * SQL NULL directly. `RETURNING` is restricted to string types here (VARIANT is deferred); the
 * result is always JSON text.
 *
 * {{{
 *   JSON_QUERY('{"a":{"x":1}}', '$.a')                          -- '{"x":1}'
 *   JSON_QUERY('{"t":["x","y"]}', '$.t')                        -- '["x","y"]'
 *   JSON_QUERY('{"t":["x","y"]}', '$.t[0]' WITH ARRAY WRAPPER)  -- '["x"]'
 *   JSON_QUERY('{"n":"Ada"}', '$.n' OMIT QUOTES)                -- 'Ada'
 * }}}
 */
// scalastyle:on line.size.limit
case class JsonQuery(
    child: Expression,
    path: String,
    returning: DataType,
    wrapper: JsonQueryWrapper,
    quotes: JsonQueryQuotes,
    onEmpty: JsonQueryBehavior,
    onError: JsonQueryBehavior)
  extends UnaryExpression
  with CodegenFallback
  with ExpectsInputTypes
  with QueryErrorsBase
  with ImplicitlyFormattedAsJson
  with RoutedSqlJsonExpression {

  override def nullable: Boolean = true

  // JSON_QUERY emits JSON text under the default KEEP QUOTES, so a lexically nested JSON_QUERY is
  // an implicit `FORMAT JSON` argument that a JSON constructor splices verbatim. OMIT QUOTES
  // instead returns a matched scalar string's decoded content (e.g. `Ada`, not `"Ada"`) -- an
  // ordinary string -- so it must be quoted, not spliced (see [[ImplicitlyFormattedAsJson]]).
  override def emitsImplicitJsonText: Boolean = quotes == JsonQueryQuotes.Keep

  // The JSON input must be a STRING; the result is JSON text.
  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeWithCollation(supportsTrimCollation = true))

  override def dataType: DataType = returning

  override def checkInputDataTypes(): TypeCheckResult = {
    val inputCheck = super.checkInputDataTypes()
    if (inputCheck.isFailure) {
      inputCheck
    } else if (!JsonPathParser.hasWildcard(path).contains(false)) {
      // The path must parse and be wildcard-free (a single value is resolved).
      DataTypeMismatch(
        errorSubClass = "INVALID_JSON_PATH",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName), "path" -> toSQLValue(path)))
    } else if (!JsonQuery.isValidReturningType(returning)) {
      // RETURNING is restricted to string types (the result is JSON text; VARIANT is deferred).
      DataTypeMismatch(
        errorSubClass = "INVALID_JSON_QUERY_RETURNING_TYPE",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName), "returningType" -> toSQLType(returning)))
    } else if (quotes == JsonQueryQuotes.Omit && wrapper != JsonQueryWrapper.Without) {
      // OMIT QUOTES applies only to an unwrapped scalar; the SQL standard forbids pairing it with
      // an array wrapper. Enforced here (not only in the parser) so a directly-constructed
      // expression cannot silently ignore the quotes clause.
      DataTypeMismatch(
        errorSubClass = "INVALID_JSON_QUERY_WRAPPER_AND_QUOTES",
        messageParameters = Map("functionName" -> toSQLId(prettyName)))
    } else {
      TypeCheckResult.TypeCheckSuccess
    }
  }

  // Path parsed once (the grammar makes it a string literal). `checkInputDataTypes` guarantees it
  // parses and is wildcard-free, so the evaluator is only built for a valid path.
  @transient private lazy val evaluator: JsonTableEvaluator =
    JsonTableEvaluator(JsonPathParser.parse(path).getOrElse(Nil), explodeRoot = false)

  // Handle the ON EMPTY / ON ERROR case per the configured behavior.
  private def onEmptyResult(): Any = behaviorResult(onEmpty, isEmpty = true)
  private def onErrorResult(): Any = behaviorResult(onError, isEmpty = false)

  private def behaviorResult(behavior: JsonQueryBehavior, isEmpty: Boolean): Any = behavior match {
    case JsonQueryBehavior.Null => null
    case JsonQueryBehavior.EmptyArray => JsonQuery.EmptyArrayText
    case JsonQueryBehavior.EmptyObject => JsonQuery.EmptyObjectText
    case JsonQueryBehavior.Error =>
      if (isEmpty) throw QueryExecutionErrors.jsonQueryOnEmptyError(prettyName, path, cause = null)
      else throw QueryExecutionErrors.jsonQueryOnErrorError(prettyName, path, cause = null)
  }

  // Apply the array-wrapper and quotes clauses to a matched value. `raw` is its serialized JSON
  // text, `unquoted` is the OMIT QUOTES form (a string's decoded content; `raw` otherwise, so OMIT
  // QUOTES is a no-op for objects, arrays, and non-string scalars), and `structural` is true for an
  // object or array match (rather than a scalar, incl. JSON null).
  private def wrapAndQuote(raw: UTF8String, unquoted: UTF8String, structural: Boolean): UTF8String =
    wrapper match {
      case JsonQueryWrapper.Without =>
        // OMIT QUOTES reuses the string decoded during the lookup rather than re-parsing the
        // serialized fragment; OMIT QUOTES combined with a wrapper is rejected at analysis time.
        if (quotes == JsonQueryQuotes.Omit) unquoted else raw
      case JsonQueryWrapper.Unconditional => JsonQuery.wrapInArray(raw)
      // CONDITIONAL wraps only a scalar; an object or array is already a structural result.
      case JsonQueryWrapper.Conditional => if (structural) raw else JsonQuery.wrapInArray(raw)
    }

  override def eval(input: InternalRow): Any = {
    val json = child.eval(input).asInstanceOf[UTF8String]
    // NULL input propagates to NULL (not ON EMPTY / ON ERROR), matching ANSI and the other engines.
    if (json == null) return null
    evaluator.queryLookup(json, omitQuotes = quotes == JsonQueryQuotes.Omit) match {
      // Malformed / non-single-value input.
      case None => onErrorResult()
      // Path matched nothing.
      case Some(JsonQueryLookup.Missing) => onEmptyResult()
      // Matched a value: serialize it, applying the wrapper and quotes clauses.
      case Some(JsonQueryLookup.Found(raw, structural, unquoted)) =>
        wrapAndQuote(raw, unquoted, structural)
    }
  }

  override def prettyName: String = "json_query"

  override def sql: String = sqlString(forceBuiltinOwnership = true, _.sql)

  // See [[RoutedSqlJsonExpression]] for `forceBuiltinOwnership` and `renderChild`.
  private[sql] def sqlString(
      forceBuiltinOwnership: Boolean,
      renderChild: Expression => String): String = {
    // Reference identity, not value equality, so an explicitly collated `RETURNING STRING COLLATE
    // UTF8_BINARY` (a distinct instance that compares `==` to the companion) is still rendered.
    // Only the companion (by reference) renders nothing -- reached by omission and by a plain
    // `RETURNING STRING` (see `DataTypeAstBuilder`). Matches `JsonArray.sql`, keeping a nested
    // `JSON_QUERY` faithful when a JSON constructor splices it.
    val returningSQL = if (returning.eq(StringType)) "" else s" RETURNING ${returning.sql}"
    val wrapperSQL = wrapper match {
      case JsonQueryWrapper.Without => ""
      case JsonQueryWrapper.Unconditional => " WITH UNCONDITIONAL ARRAY WRAPPER"
      case JsonQueryWrapper.Conditional => " WITH CONDITIONAL ARRAY WRAPPER"
    }
    val quotesSQL = quotes match {
      case JsonQueryQuotes.Keep => ""
      case JsonQueryQuotes.Omit => " OMIT QUOTES"
    }
    def behaviorSQL(b: JsonQueryBehavior): String = b match {
      case JsonQueryBehavior.Null => "NULL"
      case JsonQueryBehavior.Error => "ERROR"
      case JsonQueryBehavior.EmptyArray => "EMPTY ARRAY"
      case JsonQueryBehavior.EmptyObject => "EMPTY OBJECT"
    }
    val emptySQL =
      if (onEmpty == JsonQueryBehavior.Null) "" else s" ${behaviorSQL(onEmpty)} ON EMPTY"
    val errorSQL =
      if (onError == JsonQueryBehavior.Null) "" else s" ${behaviorSQL(onError)} ON ERROR"
    // Render the path as a properly escaped string literal so bracket-quoted paths round-trip.
    val pathSQL = Literal(UTF8String.fromString(path), StringType).sql
    // Append the default `RETURNING STRING` when the render is otherwise clause-free.
    val ownershipClause =
      if (forceBuiltinOwnership && returningSQL.isEmpty && wrapperSQL.isEmpty &&
          quotesSQL.isEmpty && emptySQL.isEmpty && errorSQL.isEmpty) {
        " RETURNING STRING"
      } else {
        ""
      }
    s"JSON_QUERY(${renderChild(child)}, " +
      s"$pathSQL$returningSQL$wrapperSQL$quotesSQL$emptySQL$errorSQL$ownershipClause)"
  }

  override protected def withNewChildInternal(newChild: Expression): JsonQuery =
    copy(child = newChild)
}

object JsonQuery {
  private val EmptyArrayText: UTF8String = UTF8String.fromString("[]")
  private val EmptyObjectText: UTF8String = UTF8String.fromString("{}")
  private val ArrayOpen: UTF8String = UTF8String.fromString("[")
  private val ArrayClose: UTF8String = UTF8String.fromString("]")

  private def wrapInArray(raw: UTF8String): UTF8String =
    UTF8String.concat(ArrayOpen, raw, ArrayClose)

  /**
   * `JSON_QUERY` returns a JSON fragment as text, so RETURNING is restricted to a plain STRING here
   * (VARIANT is deferred). `CharType` / `VarcharType` extend `StringType` but carry a length that
   * `JSON_QUERY` does not enforce -- it returns the fragment verbatim without a cast -- so they are
   * rejected: the parser normalizes a SQL `CHAR`/`VARCHAR` RETURNING to STRING before construction,
   * and this guards a raw `CharType`/`VarcharType` supplied by direct Catalyst construction.
   */
  def isValidReturningType(dt: DataType): Boolean = dt match {
    case _: CharType | _: VarcharType => false
    case _: StringType => true
    case _ => false
  }
}

/**
 * Behavior of a JSON constructor's `ON NULL` clause: what to do with a NULL element (`JSON_ARRAY`)
 * or NULL-valued member (`JSON_OBJECT`). The default differs by constructor: `ABSENT ON NULL` for
 * `JSON_ARRAY`, `NULL ON NULL` for `JSON_OBJECT`.
 */
sealed trait JsonConstructorNullBehavior
object JsonConstructorNullBehavior {
  /** Include a NULL element/member as a JSON `null` value. */
  case object Null extends JsonConstructorNullBehavior
  /** Omit a NULL element/member. */
  case object Absent extends JsonConstructorNullBehavior
}

/**
 * Marker for expressions whose result is JSON text and therefore carry an implicit SQL/JSON
 * `FORMAT JSON`: when such an expression is written *directly* as a lexical argument of a JSON
 * constructor (e.g. `JSON_ARRAY` or `JSON_OBJECT`), its value is spliced in verbatim rather than
 * quoted as a JSON string:
 *
 * {{{
 *   JSON_ARRAY(JSON_ARRAY(1))   -- '[[1]]'    (spliced; not the quoted string '["[1]"]')
 * }}}
 *
 * The parser records each argument's lexical splice decision (see `AstBuilder.visitJsonArray` /
 * `visitJsonObject`), and analysis can add a splice for a resolved qualified or routed constructor
 * (see `ImplicitlyFormattedAsJson.splicesThroughCollationCast`). The constructor then freezes the
 * decision, so an optimizer rewrite (e.g. `CollapseProject`) cannot change it.
 *
 * Most implementers always emit JSON text, so `emitsImplicitJsonText` defaults to true. An
 * implementer with a mode that instead emits a plain (non-JSON) string overrides it so that mode
 * takes the ordinary-string (quoted) path in a JSON constructor rather than being spliced:
 * `JSON_QUERY(... OMIT QUOTES)` returns a matched scalar string's decoded content (e.g. `Ada`, not
 * `"Ada"`), which is an ordinary string, so `JsonQuery` returns true only under the default
 * `KEEP QUOTES`.
 */
trait ImplicitlyFormattedAsJson extends Expression {
  /** Whether this specific instance actually emits JSON text (see the trait doc). */
  def emitsImplicitJsonText: Boolean = true
}

object ImplicitlyFormattedAsJson {
  /**
   * Whether `e` may emit JSON text: true also for a [[RoutedJsonConstructor]], whose owner is not
   * decided yet. The splice decision itself is [[isLexicallySpliced]] in the parser and
   * [[splicesThroughCollationCast]] for a resolved argument. Sees through `Collate`, which only
   * changes the collation, but not `Cast`: `CAST(... AS STRING)` is how a user (and
   * `JsonArray.sql`) asks for the value to be quoted.
   */
  @scala.annotation.tailrec
  def isImplicitlyJson(e: Expression): Boolean = e match {
    case c: Collate => isImplicitlyJson(c.child)
    case i: ImplicitlyFormattedAsJson => i.emitsImplicitJsonText
    case _ => false
  }

  /**
   * The parser's splice decision: like [[isImplicitlyJson]], but false for a
   * [[RoutedJsonConstructor]], whose owner (and so whether it emits JSON) is not known yet. The
   * enclosing constructor decides it from the resolved argument instead.
   */
  @scala.annotation.tailrec
  def isLexicallySpliced(e: Expression): Boolean = e match {
    case c: Collate => isLexicallySpliced(c.child)
    case _: RoutedJsonConstructor => false
    case i: ImplicitlyFormattedAsJson => i.emitsImplicitJsonText
    case _ => false
  }

  /**
   * The splice decision for a resolved argument, used by the builders and by the parser wrappers
   * when they finalize their flags. Like [[isImplicitlyJson]], but also sees through:
   *  - an `Alias`, e.g. a GROUP BY alias that fixed-point analysis substitutes with the alias kept;
   *  - the collation `Cast` that the analyzer adds under an object or view default collation,
   *    placed directly on the producer, under any number of `Collate`s.
   * A user cast, including `string(...)`, still makes the value quoted.
   */
  @scala.annotation.tailrec
  def splicesThroughCollationCast(e: Expression): Boolean = e match {
    case a: Alias => splicesThroughCollationCast(a.child)
    case c: Collate => splicesThroughCollationCast(c.child)
    case c: Cast if isAnalyzerCollationCast(c) => splicesThroughCollationCast(c.child)
    case i: ImplicitlyFormattedAsJson => i.emitsImplicitJsonText
    case _ => false
  }

  /** Drops the `Alias`es that [[splicesThroughCollationCast]] sees through, for SQL rendering. */
  private[sql] def stripAliases(e: Expression): Expression = e match {
    case a: Alias => stripAliases(a.child)
    case c: Collate => c.copy(child = stripAliases(c.child))
    case _ => e
  }

  private def isAnalyzerCollationCast(c: Cast): Boolean = {
    // The default-collation rules only recolor a string producer of the default `StringType`, and
    // never mark the cast user-specified or recolored. `string(...)` has no user mark, but it wraps
    // a `Collate`, wraps an explicitly collated producer, or keeps the collation, so it is rejected
    // too.
    if (!c.child.isInstanceOf[DefaultStringProducingExpression]) return false
    (c.dataType, c.child.dataType) match {
      case (to: StringType, from: StringType) =>
        from.eq(StringType) && to != from && !c.containsTag(Cast.USER_SPECIFIED_CAST) &&
          !c.containsTag(Cast.RECOLORED_USER_CAST)
      case _ => false
    }
  }
}

// scalastyle:off line.size.limit
/**
 * The SQL:2016 `JSON_ARRAY` constructor function (feature T811) constructs a JSON array from
 * a list of values, with optional `(NULL | ABSENT) ON NULL` control and `RETURNING` type clause.
 *
 * `NULL ON NULL` (non-default) keeps NULL elements as JSON `null` values.
 * `ABSENT ON NULL` (default per the standard) omits NULL elements.
 * RETURNING defaults to STRING.
 *
 * `formatJson(i)` marks element `i` as already-JSON text (SQL/JSON `FORMAT JSON`), so it is spliced
 * in verbatim instead of quoted as a string: implicitly for a nested JSON producer (a JSON
 * constructor or a `KEEP QUOTES` `JSON_QUERY`), explicitly for `... FORMAT JSON`. It is decided
 * before this node is built (see [[ImplicitlyFormattedAsJson]]) and is a plain field, not derived
 * from the child, so an optimizer rewrite of the child (e.g. `CollapseProject`) cannot change it.
 *
 * {{{
 *   JSON_ARRAY(1, 'x', true)                    -- '[1,"x",true]'
 *   JSON_ARRAY(1, NULL, 3)                      -- '[1,3]'   (ABSENT ON NULL default)
 *   JSON_ARRAY(1, NULL, 3 NULL ON NULL)         -- '[1,null,3]'
 *   JSON_ARRAY()                                -- '[]'
 *   JSON_ARRAY(JSON_ARRAY(1))                   -- '[[1]]'   (nested constructor: implicit FORMAT JSON)
 *   JSON_ARRAY('[1,2]')                         -- '["[1,2]"]'   (plain string: quoted)
 *   JSON_ARRAY('[1,2]' FORMAT JSON)             -- '[[1,2]]'   (explicit FORMAT JSON: spliced raw)
 * }}}
 */
// scalastyle:on line.size.limit
case class JsonArray(
    values: Seq[Expression],
    formatJson: Seq[Boolean],
    needsValidation: Seq[Boolean],
    nullBehavior: JsonConstructorNullBehavior,
    returning: DataType,
    timeZoneId: Option[String] = None)
  extends Expression
  with TimeZoneAwareExpression
  with CodegenFallback
  with ExpectsInputTypes
  with QueryErrorsBase
  with DefaultStringProducingExpression
  with ImplicitlyFormattedAsJson
  with RoutedSqlJsonExpression {

  // `formatJson(i)`: element `i` is spliced, not quoted. `needsValidation(i)`: its text is user
  // input to validate at eval (an explicit `FORMAT JSON` on a non-constructor). Both are fixed
  // when this node is built (see `StockJsonConstructor.finalizeFlags`), so a later cast around a
  // child cannot change them. A validated element is always spliced.
  assert(values.length == formatJson.length && values.length == needsValidation.length,
    "JsonArray requires one formatJson and one needsValidation flag per value")
  assert(needsValidation.lazyZip(formatJson).forall((nv, fj) => !nv || fj),
    "JsonArray needsValidation implies formatJson")

  // True iff some element carries an *explicit* `FORMAT JSON` on a non-constructor: such a value is
  // arbitrary user text validated at eval, so it can throw and must not be constant-folded. A
  // nested (implicit) constructor produces well-formed JSON by construction and never throws here.
  // Read straight off the frozen `needsValidation` flags -- never re-derived from the (possibly
  // rewritten) child expressions -- so it drives both `throwable` and the `foldable` exclusion.
  private lazy val hasExplicitFormatJson: Boolean = needsValidation.contains(true)

  // Throwable only when the expression can actually throw at eval: when an element carries an
  // explicit `FORMAT JSON` (validated, may throw on malformed text) or when a child is itself
  // throwable. A plain `JSON_ARRAY(...)` with no explicit `FORMAT JSON` and no throwable children
  // cannot throw (RETURNING is restricted to string types at analysis, so the result cast is
  // STRING -> STRING), so leaving it non-throwable lets `PushPredicateThroughJoin` push safe
  // filters like `JSON_ARRAY(k) = '[42]'` below a join.
  override lazy val throwable: Boolean = children.exists(_.throwable) || hasExplicitFormatJson

  // A non-throwing JSON array constructor always yields a value: NULL elements are dropped or
  // rendered as JSON `null` (never propagated), the empty argument list yields `[]`, and the
  // STRING -> STRING RETURNING cast cannot null a non-null input. For throwable shapes, report
  // nullable conservatively so `NullPropagation` does not fold `JSON_ARRAY(...) IS [NOT] NULL` and
  // accidentally skip evaluation-time validation or child exceptions.
  override def nullable: Boolean = throwable

  // The default RETURNING is a plain STRING, so mix in `DefaultStringProducingExpression` (above)
  // to let `ApplyDefaultCollation` cast the result to a non-default object/session collation (e.g.
  // `CREATE TABLE ... DEFAULT COLLATION UTF8_LCASE AS SELECT JSON_ARRAY(...)`). The `dataType`
  // override below stays authoritative when RETURNING is given explicitly.

  // A constant argument list has no per-row state, so let `ConstantFolding` evaluate the whole
  // constructor once instead of serializing JSON row by row. But only fold shapes that cannot throw
  // at eval: an explicit `FORMAT JSON` value is validated and may throw on malformed text, and
  // `ConstantFolding` evaluates foldables outside conditional branches eagerly -- folding such a
  // shape would surface the error at optimization even for rows a later filter/join would drop. A
  // nested (implicit FORMAT JSON) value is produced by a constructor and is never malformed, so it
  // stays foldable, and its rawness round-trips through `.sql` via an explicit `FORMAT JSON`.
  override def foldable: Boolean = children.forall(_.foldable) && !hasExplicitFormatJson

  override def children: Seq[Expression] = values

  override def inputTypes: Seq[AbstractDataType] = values.map(_ => AnyDataType)

  override def dataType: DataType = returning

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override def checkInputDataTypes(): TypeCheckResult = {
    // A constructor emits JSON text, so RETURNING is restricted to string types (VARIANT is a
    // deferred extension). CHAR/VARCHAR are normalized to STRING by the parser.
    if (!JsonArray.isValidReturningType(returning)) {
      DataTypeMismatch(
        errorSubClass = "INVALID_JSON_RETURNING_TYPE",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName), "returningType" -> toSQLType(returning)))
    } else {
      // Validate each element up front rather than failing at runtime: a FORMAT JSON element must
      // be a string carrying JSON text, and every other element must be serializable to JSON. The
      // latter mirrors `to_json`'s analysis-time `JacksonUtils.verifyType` check.
      var result: TypeCheckResult = TypeCheckResult.TypeCheckSuccess
      var i = 0
      while (i < values.length && result == TypeCheckResult.TypeCheckSuccess) {
        val dt = values(i).dataType
        if (formatJson(i) && !(dt.isInstanceOf[StringType] || dt == NullType)) {
          // A FORMAT JSON element must carry JSON text (string), but an untyped NULL literal is
          // allowed: `eval` handles nulls (ABSENT/NULL ON NULL) before it would ever splice, so
          // `JSON_ARRAY(NULL FORMAT JSON)` behaves like any other NULL element.
          result = DataTypeMismatch(
            errorSubClass = "INVALID_JSON_FORMAT_JSON_INPUT",
            messageParameters = Map(
              "functionName" -> toSQLId(prettyName),
              "position" -> (i + 1).toString,
              "inputType" -> toSQLType(dt)))
        } else {
          val elemCheck = JacksonUtils.verifyType(prettyName, dt)
          // `verifyType` accepts every `AtomicType`, but `JacksonGenerator` (the writer this shares
          // with `to_json`) has no serializer for the spatial atomics and would fail at runtime.
          // Reject them here so a passing analysis implies a serializable element. The scan mirrors
          // `verifyType`'s traversal (struct fields, array elements, map *values* -- map keys are
          // written via `toString`, so a spatial key is fine).
          if (elemCheck.isFailure) {
            result = elemCheck
          } else if (JsonArray.containsUnsupportedJsonType(dt)) {
            result = DataTypeMismatch(
              errorSubClass = "CANNOT_CONVERT_TO_JSON",
              messageParameters = Map(
                "name" -> toSQLId(prettyName),
                "type" -> toSQLType(dt)))
          }
        }
        i += 1
      }
      result
    }
  }

  // Reuses the mutable `castInput` row and per-element JSON writers, so it holds evaluation state
  // and must be fresh-copied before interpreted execution (matches the neighboring JSON
  // expressions).
  override def stateful: Boolean = true

  // A JSON array is heterogeneous, so each element is serialized with its own data type rather
  // than a single shared element type. We build one serializer per child, each configured as a
  // single-element `ArrayType(child.dataType)`; serializing `[value]` yields the text `[<frag>]`,
  // whose outer brackets we strip to recover the element fragment `<frag>`. This reuses the same
  // Jackson generation path as `to_json`, so numbers, decimals, datetimes, and nested structures
  // are rendered correctly.
  @transient private lazy val resolvedZoneId: String =
    timeZoneId.getOrElse(SQLConf.get.sessionLocalTimeZone)

  @transient private lazy val elementEvaluators: Array[StructsToJsonEvaluator] =
    new Array[StructsToJsonEvaluator](values.length)

  @transient private lazy val cachedValidatedFormatJsonTexts: Array[String] =
    new Array[String](values.length)

  @transient private lazy val singleElem: Array[Any] = new Array[Any](1)

  // Wraps the reused `singleElem` array by reference (GenericArrayData does not copy), so a single
  // instance is shared across elements and rows: `appendRenderedElement` mutates `singleElem` in
  // place and the serializer reads it synchronously.
  @transient private lazy val singleElemArray: GenericArrayData = new GenericArrayData(singleElem)

  @transient private lazy val castInput: GenericInternalRow = new GenericInternalRow(1)

  @transient private lazy val returningCast: Expression =
    Cast(BoundReference(0, StringType, nullable = true), returning, timeZoneId, EvalMode.ANSI)

  @transient private lazy val formatJsonFactory: JsonFactory = new JsonFactory()

  // A FORMAT JSON element is spliced into the result verbatim, so it must itself be exactly one
  // well-formed JSON value. `checkInputDataTypes` only guarantees the argument is string-typed; a
  // string carrying `1,2` or `{bad` would otherwise corrupt the surrounding array into invalid or
  // unintended JSON (e.g. `JSON_ARRAY('1,2' FORMAT JSON)` -> `[1,2]`). Validate the runtime value
  // before appending: parse one value and require that nothing follows it.
  private def validateJsonText(idx: Int, text: String): Unit = {
    val valid =
      try {
        Utils.tryWithResource(formatJsonFactory.createParser(text)) { parser =>
          if (parser.nextToken() == null) {
            false // empty / whitespace-only input carries no JSON value
          } else {
            // For a scalar this is a no-op; for an array/object it advances to the matching close.
            parser.skipChildren()
            parser.nextToken() == null // reject anything trailing the first value
          }
        }
      } catch {
        case _: JsonProcessingException => false
      }
    if (!valid) {
      throw QueryExecutionErrors.invalidJsonFormatJsonValueError(prettyName, idx + 1, text)
    }
  }

  // Render a single non-null element to its JSON fragment via its own-typed serializer, appending
  // it straight into the result builder.
  // TODO(SPARK-58730): this serializes each element as a one-element array and strips the brackets,
  // so a row with N values does N Jackson flushes plus an intermediate string allocation each. A
  // JSON_ARRAY-specific evaluator that opens the top-level array once and writes each element into
  // the shared generator (and codegen for the whole path) would avoid this per-element trip.
  private def appendRenderedElement(sb: java.lang.StringBuilder, idx: Int, value: Any): Unit = {
    singleElem(0) = value
    var evaluator = elementEvaluators(idx)
    if (evaluator == null) {
      evaluator = StructsToJsonEvaluator(
        Map.empty, ArrayType(values(idx).dataType), Some(resolvedZoneId))
      elementEvaluators(idx) = evaluator
    }
    // Take the Java String directly (via `evaluateString`) rather than `evaluate`'s `UTF8String`,
    // which we would immediately decode back to a String here.
    val arrJson = evaluator.evaluateString(singleElemArray)
    // `arrJson` is "[<frag>]" (compact, no spaces); append just the interior fragment so the
    // serialized text is copied once, without materializing a per-element substring.
    sb.append(arrJson, 1, arrJson.length - 1)
  }

  private def formatJsonText(idx: Int, value: Any): String = {
    if (!needsValidation(idx)) {
      // Nested JSON constructor: never validated, splice as-is.
      value.asInstanceOf[UTF8String].toString
    } else if (values(idx).foldable) {
      // Foldable FORMAT JSON: validate once, cache. `JsonArray` is non-foldable when any element
      // is FORMAT JSON, so this runs per row; check the cache before decoding the constant value.
      val cached = cachedValidatedFormatJsonTexts(idx)
      if (cached != null) {
        cached
      } else {
        val text = value.asInstanceOf[UTF8String].toString
        validateJsonText(idx, text)
        cachedValidatedFormatJsonTexts(idx) = text
        text
      }
    } else {
      // Non-foldable FORMAT JSON: value varies per row, validate every row.
      val text = value.asInstanceOf[UTF8String].toString
      validateJsonText(idx, text)
      text
    }
  }

  override def eval(input: InternalRow): Any = {
    val sb = new java.lang.StringBuilder("[")
    var first = true
    var i = 0
    while (i < values.length) {
      val v = values(i).eval(input)
      // ABSENT ON NULL drops NULL elements; NULL ON NULL keeps them as JSON `null`.
      if (v != null || nullBehavior == JsonConstructorNullBehavior.Null) {
        if (!first) sb.append(",")
        first = false
        if (v == null) {
          sb.append("null")
        } else if (formatJson(i)) {
          // Already-JSON text (a nested JSON constructor or an explicit FORMAT JSON): splice it in
          // verbatim. `checkInputDataTypes` guarantees a FORMAT JSON element is string-typed. A
          // nested JSON constructor emits well-formed JSON by construction, but an explicit FORMAT
          // JSON string is arbitrary user input, so validate it is exactly one well-formed JSON
          // value before splicing to avoid corrupting the surrounding array. Whether validation is
          // needed is the fixed `needsValidation(i)` flag, not a re-derivation from the
          // (possibly rewritten) child -- an analyzer cast around a trusted nested constructor must
          // not turn into a spurious per-row validation.
          sb.append(formatJsonText(i, v))
        } else {
          appendRenderedElement(sb, i, v)
        }
      }
      i += 1
    }
    sb.append("]")
    val jsonStr = UTF8String.fromString(sb.toString)
    if (returning == StringType) {
      jsonStr
    } else {
      castInput.update(0, jsonStr)
      returningCast.eval(castInput)
    }
  }

  override def prettyName: String = "json_array"

  override def sql: String = sqlString(forceBuiltinOwnership = true, _.sql)

  // See [[RoutedSqlJsonExpression]] for `forceBuiltinOwnership` and `renderChild`.
  private[sql] def sqlString(
      forceBuiltinOwnership: Boolean,
      renderChild: Expression => String): String = {
    // `v` is a JSON producer itself, so it renders without `FORMAT JSON`.
    def directlyImplicit(v: Expression): Boolean = v match {
      case i: ImplicitlyFormattedAsJson => i.emitsImplicitJsonText
      case _ => false
    }
    // `Alias.sql` renders `AS name`, which cannot precede `FORMAT JSON`.
    val rendered = values.zip(formatJson).map { case (v, isJson) =>
      (if (isJson) ImplicitlyFormattedAsJson.stripAliases(v) else v, isJson)
    }
    val valuesSQL = rendered.map { case (v, isJson) =>
      // Emit SQL that reparses to the same splice/quote decision as the frozen `formatJson` flag.
      // The parser splices a value iff it is an explicit `FORMAT JSON` or a lexically-nested JSON
      // constructor (see `AstBuilder.visitJsonArray`), so the rendering depends on the flag and the
      // (possibly analyzer/optimizer-rewritten) child:
      //  - spliced + child is not a *bare* JSON constructor: render an explicit `FORMAT JSON` so
      //    reparse splices it. This covers a plain FORMAT JSON string, an inlined `Cast`, and a
      //    `Collate`-wrapped nested constructor alike -- crucially without depending on reparse
      //    re-deriving implicit JSON through the wrapper's rendering (e.g. `Collate.sql` renders
      //    function-style `collate(child, c)`, which reparse would not recognize as implicit).
      //  - quoted + child would reparse as implicit JSON (a bare or `Collate`-wrapped constructor
      //    an optimizer inlined into a quoted position): render through a neutral
      //    `CAST(... AS STRING)` so reparse keeps it quoted (splicing would flip ["[1]"] to [[1]]).
      //  - otherwise the child's shape already reproduces the flag, so render it as-is.
      // Note: the splice test uses the *direct* child (only a bare implicit value round-trips
      // implicitly); the quote test sees through a value-preserving `Collate` (but not a `Cast`,
      // since the neutralization above relies on a cast reparsing as not-implicit).
      val transitivelyImplicit = ImplicitlyFormattedAsJson.isImplicitlyJson(v)
      if (isJson && !directlyImplicit(v)) {
        s"${renderChild(v)} FORMAT JSON"
      } else if (!isJson && transitivelyImplicit) {
        s"CAST(${renderChild(v)} AS STRING)"
      } else {
        renderChild(v)
      }
    }.mkString(", ")
    // Reference identity, not value equality: an explicitly collated `RETURNING STRING COLLATE
    // UTF8_BINARY` is a distinct instance that compares `==` to the companion, so `==` would drop
    // it. Only the companion (by reference) renders nothing -- reached by omission and by a plain
    // `RETURNING STRING`, which `DataTypeAstBuilder` maps to the companion. (A non-default
    // collation is not `==` to the companion anyway, since StringType.equals compares constraint.)
    val returningSQL = if (returning.eq(StringType)) "" else s" RETURNING ${returning.sql}"
    // The non-default `NULL ON NULL` always renders. Canonical `sql` (`forceBuiltinOwnership`) also
    // appends the default `ABSENT ON NULL` so the reparse stays on the direct grammar path instead
    // of routing to a shadowing routine; the pretty form omits it to keep column names clean.
    // Mirrors `JsonObjectExpr`.
    val nullSQL = nullBehavior match {
      case JsonConstructorNullBehavior.Null => " NULL ON NULL"
      case JsonConstructorNullBehavior.Absent =>
        if (forceBuiltinOwnership) " ABSENT ON NULL" else ""
    }
    // A zero-element array drops the leading space of its clauses (`JSON_ARRAY(ABSENT ON NULL)`).
    val clausesSQL = s"$nullSQL$returningSQL"
    val inner = if (values.isEmpty) clausesSQL.stripPrefix(" ") else s"$valuesSQL$clausesSQL"
    s"JSON_ARRAY($inner)"
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): JsonArray =
    copy(values = newChildren)
}

object JsonArray {
  /**
   * `JSON_ARRAY` returns JSON text, so RETURNING is restricted to a plain STRING (VARIANT is
   * deferred). `CharType` / `VarcharType` extend `StringType` but carry a length that `JSON_ARRAY`
   * does not enforce -- it serializes the fragment itself without a length-checking cast -- so they
   * are rejected: the parser normalizes a SQL `CHAR`/`VARCHAR` RETURNING to STRING before
   * construction, and this guards a raw `CharType`/`VarcharType` supplied by direct Catalyst
   * construction.
   */
  def isValidReturningType(dt: DataType): Boolean = dt match {
    case _: CharType | _: VarcharType => false
    case _: StringType => true
    case _ => false
  }

  /**
   * Whether `dt` contains a spatial atomic (`GEOMETRY` / `GEOGRAPHY`) in a position that
   * `JacksonGenerator` would have to serialize. These are `AtomicType`s that
   * `JacksonUtils.verifyType` accepts but the JSON writer has no serializer for, so they must be
   * rejected at analysis. The traversal mirrors `verifyType`: it descends into struct fields, array
   * elements, and map *values* (map keys are written via `toString`, so a spatial key is fine) and
   * unwraps UDTs.
   */
  def containsUnsupportedJsonType(dt: DataType): Boolean = dt match {
    case _: GeometryType | _: GeographyType => true
    case st: StructType => st.exists(f => containsUnsupportedJsonType(f.dataType))
    case at: ArrayType => containsUnsupportedJsonType(at.elementType)
    case mt: MapType => containsUnsupportedJsonType(mt.valueType)
    case udt: UserDefinedType[_] => containsUnsupportedJsonType(udt.sqlType)
    case _ => false
  }
}

/**
 * A parsed `JSON_ARRAY(...)` / `JSON_OBJECT(...)` that keeps the parser's splice flags until its
 * children resolve; the resolved children can then add splices the parser could not see (e.g. a
 * qualified `builtin.json_array(...)` argument). [[UnresolvedRoutedJsonQuery]] has no flags; it
 * only marks a `JSON_QUERY(...)` constructor value as a possible JSON producer.
 *
 * The built-in owns a [[StockJsonConstructor]]. A [[RoutedJsonConstructor]] can be owned by a
 * same-named routine or an `injectFunction` replacement, and then resolves as an ordinary call.
 */
sealed trait UnresolvedJsonConstructor extends Unevaluable with ImplicitlyFormattedAsJson {
  def routeThroughResolution: Boolean
  /** The arguments a routine owning the call receives. */
  def arguments: Seq[Expression] = children
  /** The built-in expression, with the splice flags finalized. */
  def toBuiltin: Expression
  /** The ordinary call this stands for when a routine owns the name. */
  def toUnresolvedFunction: UnresolvedFunction = CurrentOrigin.withOrigin(origin) {
    UnresolvedFunction(prettyName, arguments, isDistinct = false)
  }

  override def dataType: DataType = throw new UnresolvedException("dataType")
  override def nullable: Boolean = throw new UnresolvedException("nullable")
  override lazy val resolved: Boolean = false
  final override val nodePatterns: Seq[TreePattern] = Seq(UNRESOLVED_JSON_CONSTRUCTOR)
}

/**
 * An [[UnresolvedJsonConstructor]] the built-in owns: a call with a clause or explicit
 * `FORMAT JSON`, or a routed call the built-in turned out to own.
 */
sealed trait StockJsonConstructor
  extends UnresolvedJsonConstructor
  with DefaultStringProducingExpression {
  def returning: DataType
  override def toBuiltin: TimeZoneAwareExpression
  final override def routeThroughResolution: Boolean = false
  // Report the RETURNING type, so an explicit `RETURNING STRING COLLATE c` is not recolored to the
  // object or view default collation.
  override def dataType: DataType = returning

  // Keep every parser flag and add a splice for each resolved child that is a JSON producer. Such a
  // child is a trusted constructor, so it never needs validation.
  protected def finalizeFlags(
      parserFlags: Seq[Boolean],
      needsValidation: Seq[Boolean],
      values: Seq[Expression]): (Seq[Boolean], Seq[Boolean]) = {
    val splices = values.map(ImplicitlyFormattedAsJson.splicesThroughCollationCast)
    (parserFlags.lazyZip(splices).map(_ || _), needsValidation.lazyZip(splices).map(_ && !_))
  }
}

/**
 * A clause-free [[UnresolvedJsonConstructor]] whose owner is decided during resolution. Not a
 * `DefaultStringProducingExpression`: until the owner is known it stands for an ordinary call, so
 * default-collation rules must not cast it (a shadow keeps its own result type).
 */
sealed trait RoutedJsonConstructor extends UnresolvedJsonConstructor {
  final override def routeThroughResolution: Boolean = true
  /**
   * The built-in-owned form with the clause-free defaults, once the built-in owns the call: a
   * [[StockJsonConstructor]], or for `JSON_QUERY` the built-in expression itself.
   */
  def toStock: Expression
  override def toBuiltin: Expression = toStock match {
    case s: StockJsonConstructor => s.toBuiltin
    case e => e
  }
}

case class UnresolvedJsonArray(
    values: Seq[Expression],
    formatJson: Seq[Boolean],
    needsValidation: Seq[Boolean],
    nullBehavior: JsonConstructorNullBehavior,
    returning: DataType)
  extends StockJsonConstructor {
  assert(values.length == formatJson.length && values.length == needsValidation.length,
    "UnresolvedJsonArray requires one formatJson and one needsValidation flag per value")
  assert(needsValidation.lazyZip(formatJson).forall((nv, fj) => !nv || fj),
    "UnresolvedJsonArray needsValidation implies formatJson")
  override def children: Seq[Expression] = values
  override def prettyName: String = "json_array"
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): UnresolvedJsonArray = copy(values = newChildren)

  override def toBuiltin: JsonArray = {
    val (finalFormatJson, finalNeedsValidation) = finalizeFlags(formatJson, needsValidation, values)
    JsonArray(values, finalFormatJson, finalNeedsValidation, nullBehavior, returning)
  }
}

/**
 * A clause-free `JSON_ARRAY(...)` with a nested JSON producer argument, or one written directly as
 * a JSON constructor's value.
 */
case class UnresolvedRoutedJsonArray(values: Seq[Expression], formatJson: Seq[Boolean])
  extends RoutedJsonConstructor {
  assert(values.length == formatJson.length,
    "UnresolvedRoutedJsonArray requires one formatJson flag per value")
  override def children: Seq[Expression] = values
  override def prettyName: String = "json_array"
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): UnresolvedRoutedJsonArray = copy(values = newChildren)

  override def toStock: UnresolvedJsonArray = UnresolvedJsonArray(
    values, formatJson, values.map(_ => false), JsonConstructorNullBehavior.Absent, StringType)
}

case class UnresolvedJsonObject(
    members: Seq[(Expression, Expression)],
    rawJson: Seq[Boolean],
    needsValidation: Seq[Boolean],
    nullBehavior: JsonConstructorNullBehavior,
    returning: DataType)
  extends StockJsonConstructor {
  assert(members.length == rawJson.length && members.length == needsValidation.length,
    "UnresolvedJsonObject requires one rawJson and one needsValidation flag per member")
  @transient private lazy val childrenSeq: Seq[Expression] =
    members.flatMap { case (k, v) => Seq(k, v) }
  override def children: Seq[Expression] = childrenSeq
  override def prettyName: String = "json_object"
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): UnresolvedJsonObject =
    copy(members = newChildren.grouped(2).map { case Seq(k, v) => (k, v) }.toSeq)

  override def toBuiltin: JsonObjectExpr = {
    val (finalRawJson, finalNeedsValidation) =
      finalizeFlags(rawJson, needsValidation, members.map(_._2))
    JsonObjectExpr(members, finalRawJson, finalNeedsValidation, nullBehavior, returning)
  }
}

/**
 * A clause-free `JSON_OBJECT(...)` with a nested JSON producer value, or one written directly as a
 * JSON constructor's value.
 */
case class UnresolvedRoutedJsonObject(members: Seq[(Expression, Expression)], rawJson: Seq[Boolean])
  extends RoutedJsonConstructor {
  assert(members.length == rawJson.length,
    "UnresolvedRoutedJsonObject requires one rawJson flag per member")
  @transient private lazy val childrenSeq: Seq[Expression] =
    members.flatMap { case (k, v) => Seq(k, v) }
  override def children: Seq[Expression] = childrenSeq
  override def prettyName: String = "json_object"
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): UnresolvedRoutedJsonObject =
    copy(members = newChildren.grouped(2).map { case Seq(k, v) => (k, v) }.toSeq)

  override def toStock: UnresolvedJsonObject = UnresolvedJsonObject(
    members, rawJson, members.map(_ => false), JsonConstructorNullBehavior.Null, StringType)
}

/**
 * A clause-free `JSON_QUERY(...)` written directly as a JSON constructor's value. It routes like
 * the flat call; the wrapper only tells the enclosing constructor that this value may emit JSON.
 */
case class UnresolvedRoutedJsonQuery(child: Expression, path: String)
  extends RoutedJsonConstructor {
  override def children: Seq[Expression] = Seq(child)
  override def arguments: Seq[Expression] = Seq(child, Literal(path))
  override def prettyName: String = "json_query"
  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): UnresolvedRoutedJsonQuery =
    copy(child = newChildren.head)

  override def toStock: JsonQuery = JsonQueryExpressionBuilder.buildWithPath(child, path)
}

// Built-in forms for the plain SQL/JSON constructor and path-function calls that `AstBuilder`
// routes through function resolution. Each rebuilds its expression with the standard clause
// defaults when unshadowed.

@ExpressionDescription(
  usage = "_FUNC_([expr[, ...]]) - Returns a JSON array string with NULL elements dropped.",
  arguments = """
    Arguments:
      * expr - the elements to place in the array.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1, 'x', true);
       [1,"x",true]
      > SELECT _FUNC_(1, NULL, 3);
       [1,3]
      > SELECT _FUNC_();
       []
  """,
  since = "4.4.0",
  group = "json_funcs")
object JsonArrayExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    // Splice a JSON producer argument, as the JSON_ARRAY(...) syntax does
    // (`builtin.json_array(json_array(1))` is `[[1]]`). There is no explicit FORMAT JSON here, so
    // nothing needs validation.
    val formatJson = expressions.map(ImplicitlyFormattedAsJson.splicesThroughCollationCast)
    val needsValidation = expressions.map(_ => false)
    JsonArray(expressions, formatJson, needsValidation, JsonConstructorNullBehavior.Absent,
      StringType)
  }
}

@ExpressionDescription(
  usage =
    "_FUNC_([key, value [, key, value ...]]) - Returns a JSON object string built from the " +
      "given key/value pairs.",
  arguments = """
    Arguments:
      * key - a non-null string naming an object member.
      * value - the member's value.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('id', 7, 'name', 'Ada');
       {"id":7,"name":"Ada"}
      > SELECT _FUNC_();
       {}
  """,
  since = "4.4.0",
  group = "json_funcs")
object JsonObjectExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    // The routed form is a flat `key, value, ...` list, so it must have an even length; an odd
    // count leaves a dangling key with no value.
    if (expressions.length % 2 != 0) {
      throw QueryCompilationErrors.wrongNumArgsError(
        funcName, Seq("2n (n >= 0)"), expressions.length)
    }
    // Splice a JSON producer value; serialize every other value like `to_json`. There is no
    // explicit FORMAT JSON here, so nothing needs validation.
    val taggedMembers = expressions.grouped(2).map {
      case Seq(k, v) => ((k, v), ImplicitlyFormattedAsJson.splicesThroughCollationCast(v))
    }.toSeq
    val members = taggedMembers.map(_._1)
    JsonObjectExpr(members, taggedMembers.map(_._2), members.map(_ => false))
  }
}

/**
 * Shared builder for the plain `JSON_VALUE` / `JSON_QUERY` / `JSON_EXISTS` forms. The path must
 * be a foldable string expression; the parser-only SQL/JSON syntax supplies a string literal,
 * while ordinary function-call syntax can reach this builder with any constant string expression.
 */
abstract class JsonPathExpressionBuilder extends ExpressionBuilder {
  protected def buildWithPath(jsonExpr: Expression, path: String): Expression

  override final def build(funcName: String, expressions: Seq[Expression]): Expression = {
    if (expressions.length != 2) {
      throw QueryCompilationErrors.wrongNumArgsError(funcName, Seq(2), expressions.length)
    }
    val pathExpr = expressions(1)
    pathExpr.dataType match {
      case _: StringType if pathExpr.foldable =>
        // A foldable path can still fail to evaluate (e.g. `element_at(array('$.a'), 0)`); report
        // it as an invalid `path` argument, keeping the runtime error as the cause.
        val pathValue =
          try pathExpr.eval()
          catch {
            case NonFatal(e) =>
              throw QueryCompilationErrors.cannotEvaluateParameterError(
                funcName, "path", pathExpr, e)
          }
        if (pathValue == null) {
          throw QueryCompilationErrors.unexpectedNullError("path", pathExpr)
        }
        buildWithPath(expressions.head, pathValue.toString)
      case _: StringType =>
        throw QueryCompilationErrors.nonFoldableArgumentError(
          funcName, "path", pathExpr.dataType)
      case _ =>
        throw QueryCompilationErrors.unexpectedInputDataTypeError(
          funcName, 2, StringType, pathExpr)
    }
  }
}

@ExpressionDescription(
  usage = "_FUNC_(jsonStr, path) - Extracts a SQL scalar as a string.",
  arguments = """
    Arguments:
      * jsonStr - a JSON string.
      * path - a SQL/JSON path expression given as a foldable string expression. The path must be
          wildcard-free, since a single scalar is returned.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('{"id":7,"name":"Ada"}', '$.name');
       Ada
  """,
  since = "4.4.0",
  group = "json_funcs")
object JsonValueExpressionBuilder extends JsonPathExpressionBuilder {
  override protected def buildWithPath(jsonExpr: Expression, path: String): Expression =
    JsonValue(
      jsonExpr, path, StringType, JsonValueBehavior.Null, JsonValueBehavior.Null, None, None)
}

@ExpressionDescription(
  usage = "_FUNC_(jsonStr, path) - Extracts a JSON fragment as JSON text.",
  arguments = """
    Arguments:
      * jsonStr - a JSON string.
      * path - a SQL/JSON path expression given as a foldable string expression. The path must be
          wildcard-free, since a single value is resolved.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('{"a":[1,2]}', '$.a');
       [1,2]
  """,
  since = "4.4.0",
  group = "json_funcs")
object JsonQueryExpressionBuilder extends JsonPathExpressionBuilder {
  override protected[expressions] def buildWithPath(jsonExpr: Expression, path: String): JsonQuery =
    JsonQuery(
      jsonExpr, path, StringType, JsonQueryWrapper.Without, JsonQueryQuotes.Keep,
      JsonQueryBehavior.Null, JsonQueryBehavior.Null)
}

@ExpressionDescription(
  usage = "_FUNC_(jsonStr, path) - Returns true if the path selects at least one value.",
  arguments = """
    Arguments:
      * jsonStr - a JSON string.
      * path - a SQL/JSON path expression given as a foldable string expression.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('{"a":1}', '$.a');
       true
      > SELECT _FUNC_('{"a":1}', '$.b');
       false
  """,
  since = "4.4.0",
  group = "json_funcs")
object JsonExistsExpressionBuilder extends JsonPathExpressionBuilder {
  override protected def buildWithPath(jsonExpr: Expression, path: String): Expression =
    JsonExists(jsonExpr, path, JsonExistsBehavior.False)
}

/**
 * Converts a JSON input string to a [[StructType]], [[ArrayType]], [[MapType]] or [[VariantType]]
 * with the specified schema.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(jsonStr, schema[, options]) - Returns a struct value with the given `jsonStr` and `schema`.",
  arguments = """
    Arguments:
      * jsonStr - A JSON string to parse.
      * schema - The schema to use when parsing the JSON string, given as a DDL
          formatted string or a schema expression.
      * options - Optional. A map of string key-value pairs that control how the
          JSON is parsed. By default no options are set.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('{"a":1, "b":0.8}', 'a INT, b DOUBLE');
       {"a":1,"b":0.8}
      > SELECT _FUNC_('{"time":"26/08/2015"}', 'time Timestamp', map('timestampFormat', 'dd/MM/yyyy'));
       {"time":2015-08-26 00:00:00}
      > SELECT _FUNC_('{"teacher": "Alice", "student": [{"name": "Bob", "rank": 1}, {"name": "Charlie", "rank": 2}]}', 'STRUCT<teacher: STRING, student: ARRAY<STRUCT<name: STRING, rank: INT>>>');
       {"teacher":"Alice","student":[{"name":"Bob","rank":1},{"name":"Charlie","rank":2}]}
  """,
  note = """
    A CHAR `jsonStr` is not rtrimmed; padding is parsed as trailing whitespace in the JSON
    text. CHAR/VARCHAR in `schema` is accepted when CHAR/VARCHAR are first-class
    (spark.sql.charVarchar.standardSemantics.enabled or
    spark.sql.preserveCharVarcharTypeInfo): fields are assigned (CHAR padded; overflow
    is a bad record). spark.sql.legacy.charVarcharAsString reads them as STRING. Otherwise
    the schema raises UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING. Map-key length checks require
    spark.sql.charVarchar.standardSemantics.enabled.
  """,
  group = "json_funcs",
  since = "2.2.0")
// scalastyle:on line.size.limit
case class JsonToStructs(
    schema: DataType,
    options: Map[String, String],
    child: Expression,
    timeZoneId: Option[String] = None,
    variantAllowDuplicateKeys: Boolean = SQLConf.get.getConf(SQLConf.VARIANT_ALLOW_DUPLICATE_KEYS),
    // `spark.sql.charVarchar.standardSemantics.enabled` has PERSISTED binding, so it is captured
    // here at analysis time (as the default arg, like `variantAllowDuplicateKeys`) and then
    // threaded all the way into the parser via `charVarcharStandardSemanticsOverride`. This keeps
    // a view's CHAR/VARCHAR map-key semantics tied to its creation-time flag rather than the
    // caller's session setting. (`variantAllowDuplicateKeys` is only captured, not threaded: the
    // parser still reads that one live from `SQLConf.get`.)
    charVarcharStandardSemantics: Boolean = SQLConf.get.charVarcharStandardSemantics)
  extends UnaryExpression
  with TimeZoneAwareExpression
  with CodegenFallback
  with ExpectsInputTypes
  with QueryErrorsBase {

  // The JSON input data might be missing certain fields. We force the nullability
  // of the user-provided schema to avoid data corruptions. In particular, the parquet-mr encoder
  // can generate incorrect files if values are missing in columns declared as non-nullable.
  private val nullableSchema: DataType = schema.asNullable

  override def nullable: Boolean = true
  override def nullIntolerant: Boolean = true

  final override def nodePatternsInternal(): Seq[TreePattern] = Seq(JSON_TO_STRUCT)

  // Used in `FunctionRegistry`
  def this(child: Expression, schema: Expression, options: Map[String, String]) =
    this(
      schema = ExprUtils.evalTypeExpr(schema),
      options = options,
      child = child,
      timeZoneId = None)

  def this(child: Expression, schema: Expression) = this(child, schema, Map.empty[String, String])

  def this(child: Expression, schema: Expression, options: Expression) =
    this(
      schema = ExprUtils.evalTypeExpr(schema),
      options = ExprUtils.convertToMapData(options, "from_json"),
      child = child,
      timeZoneId = None)

  override def checkInputDataTypes(): TypeCheckResult = {
    // `from_json` parses each input string as one JSON document, so the embedded array
    // splitting can never apply.
    if (CaseInsensitiveMap(options).contains(JSONOptions.EXPLODE_EMBEDDED_ARRAY)) {
      throw QueryCompilationErrors.explodeEmbeddedArrayUnsupportedUsage(
        "the from_json function")
    }
    nullableSchema match {
      case _: StructType | _: ArrayType | _: MapType | _: VariantType =>
        val checkResult = ExprUtils.checkJsonSchema(nullableSchema)
        if (checkResult.isFailure) checkResult else super.checkInputDataTypes()
      case _ =>
        DataTypeMismatch(
          errorSubClass = "INVALID_JSON_SCHEMA",
          messageParameters = Map("schema" -> toSQLType(nullableSchema)))
    }
  }

  override def dataType: DataType = nullableSchema

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  @transient
  private lazy val nameOfCorruptRecord = SQLConf.get.getConf(SQLConf.COLUMN_NAME_OF_CORRUPT_RECORD)

  @transient
  private lazy val evaluator = new JsonToStructsEvaluator(
    options, nullableSchema, nameOfCorruptRecord, timeZoneId, variantAllowDuplicateKeys,
    charVarcharStandardSemantics)
  override def stateful: Boolean = true

  override def nullSafeEval(json: Any): Any = {
    evaluator.evaluate(json.asInstanceOf[UTF8String])
  }

  override def inputTypes: Seq[AbstractDataType] =
    StringTypeWithCollation(supportsTrimCollation = true) :: Nil

  override def sql: String = schema match {
    case _: MapType => "entries"
    case _ => super.sql
  }

  override def prettyName: String = "from_json"

  override protected def withNewChildInternal(newChild: Expression): JsonToStructs =
    copy(child = newChild)
}

object JsonToStructs {
  def unapply(
      j: JsonToStructs): Option[(DataType, Map[String, String], Expression, Option[String])] =
    Some((j.schema, j.options, j.child, j.timeZoneId))
}

/**
 * Converts a [[StructType]], [[ArrayType]] or [[MapType]] to a JSON output string.
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(expr[, options]) - Returns a JSON string with a given struct value",
  arguments = """
    Arguments:
      * expr - The struct value to convert to a JSON string.
        An expression that evaluates to a struct, array, map, or variant.
      * options - Options controlling how the JSON string is produced.
        An expression that evaluates to a map. Must be a constant.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(named_struct('a', 1, 'b', 2));
       {"a":1,"b":2}
      > SELECT _FUNC_(named_struct('time', to_timestamp('2015-08-26', 'yyyy-MM-dd')), map('timestampFormat', 'dd/MM/yyyy'));
       {"time":"26/08/2015"}
      > SELECT _FUNC_(array(named_struct('a', 1, 'b', 2)));
       [{"a":1,"b":2}]
      > SELECT _FUNC_(map('a', named_struct('b', 1)));
       {"a":{"b":1}}
      > SELECT _FUNC_(map(named_struct('a', 1),named_struct('b', 2)));
       {"[1]":{"b":2}}
      > SELECT _FUNC_(map('a', 1));
       {"a":1}
      > SELECT _FUNC_(array(map('a', 1)));
       [{"a":1}]
      > SELECT _FUNC_(named_struct('b', 1, 'a', 2), map('sortKeys', 'true'));
       {"a":2,"b":1}
  """,
  group = "json_funcs",
  since = "2.2.0")
// scalastyle:on line.size.limit
case class StructsToJson(
    options: Map[String, String],
    child: Expression,
    timeZoneId: Option[String] = None)
  extends UnaryExpression
  with RuntimeReplaceable
  with ExpectsInputTypes
  with TimeZoneAwareExpression
  with DefaultStringProducingExpression
  with QueryErrorsBase {

  override def nullable: Boolean = true

  override def nodePatternsInternal(): Seq[TreePattern] = Seq(RUNTIME_REPLACEABLE)

  def this(options: Map[String, String], child: Expression) = this(options, child, None)

  // Used in `FunctionRegistry`
  def this(child: Expression) = this(Map.empty, child, None)
  def this(child: Expression, options: Expression) =
    this(
      options = ExprUtils.convertToMapData(options, "to_json"),
      child = child,
      timeZoneId = None)

  @transient
  private lazy val inputSchema = child.dataType

  override def checkInputDataTypes(): TypeCheckResult = inputSchema match {
    case dt @ (_: StructType | _: MapType | _: ArrayType | _: VariantType) =>
      JacksonUtils.verifyType(prettyName, dt)
    case _ =>
      DataTypeMismatch(
        errorSubClass = "INVALID_JSON_SCHEMA",
        messageParameters = Map("schema" -> toSQLType(child.dataType)))
  }

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override def inputTypes: Seq[AbstractDataType] = TypeCollection(ArrayType, StructType) :: Nil

  override def prettyName: String = "to_json"

  override protected def withNewChildInternal(newChild: Expression): StructsToJson =
    copy(child = newChild)

  @transient
  private lazy val evaluator = StructsToJsonEvaluator(options, inputSchema, timeZoneId)

  override def replacement: Expression = Invoke(
    Literal.create(evaluator, ObjectType(classOf[StructsToJsonEvaluator])),
    "evaluate",
    dataType,
    Seq(child),
    Seq(child.dataType)
  )
}

/**
 * A function infers schema of JSON string.
 */
@ExpressionDescription(
  usage = "_FUNC_(json[, options]) - Returns schema in the DDL format of JSON string.",
  arguments = """
    Arguments:
      * json - A JSON string whose schema is inferred.
      * options - Optional. A map of string key-value pairs that control how the
          JSON is parsed. By default no options are set.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('[{"col":0}]');
       ARRAY<STRUCT<col: BIGINT>>
      > SELECT _FUNC_('[{"col":01}]', map('allowNumericLeadingZeros', 'true'));
       ARRAY<STRUCT<col: BIGINT>>
  """,
  note = """
    A CHAR `json` argument is not rtrimmed. Padding is trailing whitespace in the sample
    document; JSON inference ignores it.
  """,
  group = "json_funcs",
  since = "2.4.0")
case class SchemaOfJson(
    child: Expression,
    options: Map[String, String])
  extends UnaryExpression
  with RuntimeReplaceable
  with DefaultStringProducingExpression
  with QueryErrorsBase {

  def this(child: Expression) = this(child, Map.empty[String, String])

  def this(child: Expression, options: Expression) = this(
      child = child,
      options = ExprUtils.convertToMapData(options, "schema_of_json"))

  override def nullable: Boolean = false

  override def checkInputDataTypes(): TypeCheckResult = {
    if (!child.foldable) {
      DataTypeMismatch(
        errorSubClass = "NON_FOLDABLE_INPUT",
        messageParameters = Map(
          "inputName" -> toSQLId("json"),
          "inputType" -> toSQLType(child.dataType),
          "inputExpr" -> toSQLExpr(child)))
    } else if (child.eval() == null) {
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_NULL",
        messageParameters = Map("exprName" -> "json"))
    } else if (!child.dataType.isInstanceOf[StringType]) {
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "inputSql" -> toSQLExpr(child),
          "inputType" -> toSQLType(child.dataType),
          "requiredType" -> toSQLType(StringType)))
    } else {
      super.checkInputDataTypes()
    }
  }

  @transient
  private lazy val evaluator: SchemaOfJsonEvaluator = SchemaOfJsonEvaluator(options)

  override def replacement: Expression = Invoke(
    Literal.create(evaluator, ObjectType(classOf[SchemaOfJsonEvaluator])),
    "evaluate",
    dataType,
    Seq(child),
    Seq(child.dataType),
    returnNullable = false)

  override def prettyName: String = "schema_of_json"

  override protected def withNewChildInternal(newChild: Expression): SchemaOfJson =
    copy(child = newChild)
}

/**
 * A function that returns the number of elements in the outermost JSON array.
 */
@ExpressionDescription(
  usage = "_FUNC_(jsonArray) - Returns the number of elements in the outermost JSON array.",
  arguments = """
    Arguments:
      * jsonArray - A JSON array. `NULL` is returned in case of any other valid JSON string,
          `NULL` or an invalid JSON.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('[1,2,3,4]');
        4
      > SELECT _FUNC_('[1,2,3,{"f1":1,"f2":[5,6]},4]');
        5
      > SELECT _FUNC_('[1,2');
        NULL
  """,
  group = "json_funcs",
  since = "3.1.0"
)
case class LengthOfJsonArray(child: Expression)
  extends UnaryExpression
  with ExpectsInputTypes
  with RuntimeReplaceable {

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeWithCollation(supportsTrimCollation = true))
  override def dataType: DataType = IntegerType
  override def nullable: Boolean = true
  override def prettyName: String = "json_array_length"

  override protected def withNewChildInternal(newChild: Expression): LengthOfJsonArray =
    copy(child = newChild)

  override def replacement: Expression = StaticInvoke(
    classOf[JsonExpressionUtils],
    dataType,
    "lengthOfJsonArray",
    Seq(child),
    inputTypes
  )
}

/**
 * A function which returns all the keys of the outermost JSON object.
 */
@ExpressionDescription(
  usage = "_FUNC_(json_object) - Returns all the keys of the outermost JSON object as an array.",
  arguments = """
    Arguments:
      * json_object - A JSON object. If a valid JSON object is given, all the keys of the outermost
          object will be returned as an array. If it is any other valid JSON string, an invalid JSON
          string or an empty string, the function returns null.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('{}');
        []
      > SELECT _FUNC_('{"key": "value"}');
        ["key"]
      > SELECT _FUNC_('{"f1":"abc","f2":{"f3":"a", "f4":"b"}}');
        ["f1","f2"]
  """,
  group = "json_funcs",
  since = "3.1.0"
)
case class JsonObjectKeys(child: Expression)
  extends UnaryExpression
  with ExpectsInputTypes
  with RuntimeReplaceable
  with DefaultStringProducingExpression {

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeWithCollation(supportsTrimCollation = true))
  override def dataType: DataType = ArrayType(super.dataType)
  override def nullable: Boolean = true
  override def prettyName: String = "json_object_keys"

  override def replacement: Expression = StaticInvoke(
    classOf[JsonExpressionUtils],
    dataType,
    "jsonObjectKeys",
    Seq(child),
    inputTypes
  )

  override protected def withNewChildInternal(newChild: Expression): JsonObjectKeys =
    copy(child = newChild)
}

/**
 * A function which returns the type of the outermost JSON value as a string.
 */
@ExpressionDescription(
  usage = "_FUNC_(json) - Returns the type of the outermost JSON value, or null if invalid.",
  arguments = """
    Arguments:
      * json - A JSON string. Returns the type of the outermost value ('object', 'array',
          'string', 'number', 'boolean', 'null'), or null for an invalid or empty string.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('{"a": 1}');
        object
      > SELECT _FUNC_('[1, 2, 3]');
        array
      > SELECT _FUNC_('123');
        number
  """,
  group = "json_funcs",
  since = "4.4.0"
)
case class JsonTypeof(child: Expression)
  extends UnaryExpression
  with ExpectsInputTypes
  with RuntimeReplaceable
  with DefaultStringProducingExpression {

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeWithCollation(supportsTrimCollation = true))
  override def nullable: Boolean = true
  override def prettyName: String = "json_typeof"

  override def replacement: Expression = StaticInvoke(
    classOf[JsonExpressionUtils],
    dataType,
    "jsonTypeof",
    Seq(child),
    inputTypes
  )

  override protected def withNewChildInternal(newChild: Expression): JsonTypeof =
    copy(child = newChild)
}

/**
 * Guards a JSON_OBJECT key: returns the key, or raises JSON_OBJECT_NULL_KEY when it is null. Wraps
 * each key inside `JsonObjectExpr.replacement` so that, as the carrier struct is evaluated left to
 * right, a null key fails before its member's value is evaluated (the key-before-value error
 * order). Internal, so it is `NonSQLExpression`; it never appears in `JsonObjectExpr.sql`.
 */
case class JsonObjectKeyGuard(child: Expression) extends UnaryExpression with NonSQLExpression {
  override def dataType: DataType = child.dataType
  // Can throw, so it is not foldable (mirrors AssertNotNull).
  override def foldable: Boolean = false
  // Raises on a null key, so the result is never null.
  override def nullable: Boolean = false

  override def eval(input: InternalRow): Any = {
    val value = child.eval(input)
    if (value == null) {
      throw QueryExecutionErrors.jsonObjectNullKeyError()
    }
    value
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val childGen = child.genCode(ctx)
    val code = childGen.code + code"""
      if (${childGen.isNull}) {
        throw QueryExecutionErrors.jsonObjectNullKeyError();
      }
     """
    ev.copy(code = code, isNull = FalseLiteral, value = childGen.value)
  }

  override protected def withNewChildInternal(newChild: Expression): JsonObjectKeyGuard =
    copy(child = newChild)
}

/**
 * The SQL:2016 `JSON_OBJECT` constructor function (feature T811): constructs a JSON object from
 * key-value pairs, written `key VALUE value`, `KEY key VALUE value`, `key : value`, or the
 * MySQL-style `key, value`.
 *
 * Keys must be non-null strings; a null key is an error. The `ON NULL` clause controls whether
 * null-valued pairs are included (NULL ON NULL, the standard default) or omitted (ABSENT ON NULL).
 *
 * A value is spliced in raw (unquoted) when it carries `FORMAT JSON` (tracked per member by
 * `rawJson`): the explicit clause (e.g. `JSON_OBJECT('a' VALUE '{"b":1}' FORMAT JSON)`), or the
 * implicit form carried by a nested JSON constructor / `JSON_QUERY` under KEEP QUOTES (see
 * `rawJsonValue`). Explicit `FORMAT JSON` on a non-constructor is arbitrary user text, so
 * `needsValidation` marks it for JSON validation at eval; a nested constructor is trusted.
 *
 * Examples:
 *   JSON_OBJECT('id' VALUE 7, 'name' VALUE 'Ada')      -> '{"id":7,"name":"Ada"}'
 *   JSON_OBJECT('id': 7, 'v': NULL)                    -> '{"id":7,"v":null}'
 *   JSON_OBJECT('id': 7, 'v': NULL ABSENT ON NULL)     -> '{"id":7}'
 *   JSON_OBJECT()                                       -> '{}'
 *
 * A clause-free call without explicit `FORMAT JSON` routes through function resolution, so a
 * same-named routine can shadow `json_object`. A call with a nested producer value
 * keeps its splice flags in an [[UnresolvedRoutedJsonObject]]; a shadow receives plain key/value
 * arguments. Other calls are owned by the built-in (see [[StockJsonConstructor]]).
 * The user-facing reference lives in `docs/sql-ref-syntax-qry-select-json-object.md`.
 */
case class JsonObjectExpr(
    members: Seq[(Expression, Expression)],
    rawJson: Seq[Boolean],
    needsValidation: Seq[Boolean],
    nullBehavior: JsonConstructorNullBehavior = JsonConstructorNullBehavior.Null,
    returning: DataType = StringType,
    timeZoneId: Option[String] = None)
  extends Expression
  with TimeZoneAwareExpression
  with QueryErrorsBase
  // Default RETURNING is a plain STRING, so `DefaultStringProducingExpression` lets
  // `ApplyDefaultCollation` cast the result to a non-default collation; the `dataType` override
  // below stays authoritative only for an explicitly collated RETURNING.
  with DefaultStringProducingExpression
  with ImplicitlyFormattedAsJson
  with RoutedSqlJsonExpression {

  // `rawJson(i)`: member `i`'s value is spliced, not quoted. `needsValidation(i)`: that text is
  // user input to validate at eval (an explicit `FORMAT JSON` on a non-constructor). Both are fixed
  // when this node is built (see `StockJsonConstructor.finalizeFlags`). A validated value is raw.
  require(members.length == rawJson.length && members.length == needsValidation.length,
    "JsonObjectExpr requires one rawJson and one needsValidation flag per member")
  require(needsValidation.lazyZip(rawJson).forall((nv, raw) => !nv || raw),
    "JsonObjectExpr needsValidation implies rawJson")

  @transient private lazy val memberArray: Array[(Expression, Expression)] =
    members.toArray

  @transient private lazy val rawJsonArray: Array[Boolean] =
    rawJson.toArray

  // Throwable only when eval can throw: a key that may be null (JSON_OBJECT_NULL_KEY), an explicit
  // `FORMAT JSON` value to validate, or a throwable child. This keeps such shapes from being pushed
  // below a filtering join.
  override lazy val throwable: Boolean =
    children.exists(_.throwable) || needsValidation.contains(true) ||
      members.exists { case (k, _) => !k.resolved || k.nullable }

  // The value is never null, but report nullable as `throwable` (like JsonArray): `NullPropagation`
  // keys off `nullable`, so a non-nullable constructor would let it fold `IS [NOT] NULL` to a
  // constant or `count(...)` to `count(1)`, skipping the eval that must raise JSON_OBJECT_NULL_KEY.
  override def nullable: Boolean = throwable

  // Only non-throwing shapes fold, so `ConstantFolding` cannot raise an error at optimization for
  // rows a filter would later drop.
  override def foldable: Boolean = children.forall(_.foldable) && !throwable

  override def dataType: DataType = returning

  // Flattened `[k0, v0, k1, v1, ...]` view, cached since `children` is walked repeatedly.
  @transient private lazy val childrenSeq: Seq[Expression] =
    memberArray.flatMap { case (k, v) => Seq(k, v) }.toImmutableArraySeq

  override def children: Seq[Expression] = childrenSeq

  override def withTimeZone(timeZoneId: String): TimeZoneAwareExpression =
    copy(timeZoneId = Option(timeZoneId))

  override def checkInputDataTypes(): TypeCheckResult = {
    val inputCheck = super.checkInputDataTypes()
    if (inputCheck.isFailure) {
      inputCheck
    } else if (!JsonObjectExpr.isValidReturningType(returning)) {
      DataTypeMismatch(
        errorSubClass = "INVALID_JSON_RETURNING_TYPE",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName),
          "returningType" -> toSQLType(returning)))
    } else {
      // Keys must be character strings (they become JSON object member names). Reject any other
      // concrete type up front so a non-string key cannot reach the StringType Jackson writer and
      // fail with an internal ClassCastException. NullType is allowed through: a null key value is
      // reported at runtime as JSON_OBJECT_NULL_KEY rather than a type error.
      val keyCheck = memberArray.iterator.map(_._1).zipWithIndex.collectFirst {
        case (k, keyIndex) if !(k.dataType.isInstanceOf[StringType] || k.dataType == NullType) =>
          DataTypeMismatch(
            errorSubClass = "UNEXPECTED_INPUT_TYPE",
            messageParameters = Map(
              "paramIndex" -> ordinalNumber(keyIndex * 2),
              "requiredType" -> toSQLType(StringType),
              "inputSql" -> toSQLExpr(k),
              "inputType" -> toSQLType(k.dataType)))
      }.getOrElse(TypeCheckResult.TypeCheckSuccess)
      if (keyCheck.isFailure) {
        keyCheck
      } else {
        // Every value must be serializable to JSON. This mirrors `to_json`'s analysis-time
        // `JacksonUtils.verifyType` check, plus a guard for the spatial atomics that check accepts
        // but `JacksonGenerator` cannot write (rejecting a runtime failure at analysis instead).
        memberArray.iterator.map(_._2).zipWithIndex
          .foldLeft(TypeCheckResult.TypeCheckSuccess: TypeCheckResult) {
            case (acc, _) if acc.isFailure => acc
            case (_, (v, valueIndex)) if rawJsonArray(valueIndex) &&
                !(v.dataType.isInstanceOf[StringType] || v.dataType == NullType) =>
              // A raw-spliced value must carry JSON text (string); NullType is allowed (eval drops
              // or emits it before splicing). Reject any other type up front, matching JSON_ARRAY's
              // FORMAT JSON check, rather than failing with a ClassCastException at eval.
              DataTypeMismatch(
                errorSubClass = "INVALID_JSON_FORMAT_JSON_INPUT",
                messageParameters = Map(
                  "functionName" -> toSQLId(prettyName),
                  // Flattened 1-based arg position, not the member ordinal (value of member i is
                  // arg 2i+2), matching the key check's `ordinalNumber(keyIndex*2)`.
                  "position" -> (valueIndex * 2 + 2).toString,
                  "inputType" -> toSQLType(v.dataType)))
            case (_, (v, _)) =>
              val elemCheck = JacksonUtils.verifyType(prettyName, v.dataType)
              if (elemCheck.isFailure) {
                elemCheck
              } else if (JsonObjectExpr.containsUnsupportedJsonType(v.dataType)) {
                DataTypeMismatch(
                  errorSubClass = "CANNOT_CONVERT_TO_JSON",
                  messageParameters = Map(
                    "name" -> toSQLId(prettyName),
                    "type" -> toSQLType(v.dataType)))
              } else {
                TypeCheckResult.TypeCheckSuccess
              }
          }
      }
    }
  }

  // The object evaluator holds a mutable JacksonGenerator, so each copy must be task-local: report
  // stateful so projections fresh-copy it (codegen embeds the evaluator per task via its `Invoke`).
  override def stateful: Boolean = true

  @transient private lazy val resolvedZoneId: String =
    timeZoneId.getOrElse(SQLConf.get.sessionLocalTimeZone)

  // Writes the whole object through one JacksonGenerator lifecycle (see [[JsonObjectEvaluator]]).
  @transient private lazy val objectEvaluator: JsonObjectEvaluator = JsonObjectEvaluator(
    memberArray.map(_._2.dataType).toImmutableArraySeq,
    rawJson,
    needsValidation,
    memberArray.map(_._2.foldable).toImmutableArraySeq,
    nullBehavior == JsonConstructorNullBehavior.Null,
    resolvedZoneId,
    prettyName)

  // Render through an `Invoke` of the object evaluator (like `to_json`) rather than mixing in
  // `CodegenFallback`, which would drop the enclosing Project from whole-stage codegen. The members
  // are carried as a struct `[key0, value0, ...]`; evaluating it left to right runs each child once
  // in order, with a `JsonObjectKeyGuard` on each key raising JSON_OBJECT_NULL_KEY before that
  // member's value. The node stays in the plan (not `RuntimeReplaceable`) so its `foldable` and
  // `throwable` overrides still gate constant-folding and predicate pushdown.
  @transient private lazy val replacement: Expression = {
    val carrierFields = memberArray.iterator.zipWithIndex.flatMap { case ((k, v), i) =>
      Seq(Literal(s"k$i"), JsonObjectKeyGuard(k), Literal(s"v$i"), v)
    }.toSeq
    val carrier = CreateNamedStruct(carrierFields)
    val render = Invoke(
      Literal.create(objectEvaluator, ObjectType(classOf[JsonObjectEvaluator])),
      "evaluate",
      StringType,
      Seq(carrier),
      Seq(carrier.dataType))
    if (returning.eq(StringType)) render else Cast(render, returning, timeZoneId, EvalMode.ANSI)
  }

  override def eval(input: InternalRow): Any = replacement.eval(input)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val gen = replacement.genCode(ctx)
    ev.copy(code = gen.code, isNull = gen.isNull, value = gen.value)
  }

  override def prettyName: String = "json_object"

  override def sql: String = sqlString(forceBuiltinOwnership = true, _.sql)

  // See [[RoutedSqlJsonExpression]] for `forceBuiltinOwnership` and `renderChild`.
  private[sql] def sqlString(
      forceBuiltinOwnership: Boolean,
      renderChild: Expression => String): String = {
    val membersSQL = members.zip(rawJson).map { case ((k, child), raw) =>
      // `Alias.sql` renders `AS name`, which cannot precede `FORMAT JSON`.
      val v = if (raw) ImplicitlyFormattedAsJson.stripAliases(child) else child
      // Render SQL that reparses to the frozen `raw` flag, regardless of optimizer rewrites of the
      // child:
      //  - raw + child still a bare implicit producer (bare, or under a pass-through COLLATE):
      //    render that bare constructor so reparse re-derives implicit raw splicing.
      //  - raw + child no longer recoverable as a constructor (constant-folded to a literal, or a
      //    Cast wrapper): render an explicit `FORMAT JSON` so reparse splices it raw.
      //  - quoted + child would reparse as implicit JSON (an optimizer-inlined constructor, bare or
      //    under COLLATE): neutralize with `CAST(... AS STRING)` so reparse keeps it quoted.
      //  - otherwise the child's shape already reproduces the flag.
      val valueSQL = (raw, JsonObjectExpr.rawJsonValue(v)) match {
        case (true, Some(c)) => renderChild(c)
        case (true, None) => s"${renderChild(v)} FORMAT JSON"
        case (false, Some(_)) => s"CAST(${renderChild(v)} AS STRING)"
        case (false, None) => renderChild(v)
      }
      s"${renderChild(k)} VALUE $valueSQL"
    }.mkString(", ")
    // Render the null-handling clause. A non-default `ABSENT ON NULL` always renders (it is part of
    // the requested semantics). The default `NULL ON NULL` is synthetic here: canonical `sql`
    // (`forceBuiltinOwnership`) appends it to force the direct grammar path on reparse (a
    // clause-free call routes through function resolution and could bind a shadowing routine), so a
    // resolved built-in round-trips to the same built-in; the never-reparsed pretty form omits it
    // so column names do not expose ownership text the user never wrote. Mirrors `JsonArray`.
    val nullSQL = nullBehavior match {
      case JsonConstructorNullBehavior.Absent => " ABSENT ON NULL"
      case JsonConstructorNullBehavior.Null => if (forceBuiltinOwnership) " NULL ON NULL" else ""
    }
    // Reference identity, not value equality: an explicitly collated `RETURNING STRING COLLATE
    // UTF8_BINARY` is a distinct instance that compares `==` to the companion, so `==` would drop
    // it. Only the companion (by reference) renders nothing -- reached by omission and by a plain
    // `RETURNING STRING`. Matches `JsonArray.sql`.
    val returningSQL = if (returning.eq(StringType)) "" else s" RETURNING ${returning.sql}"
    // `trim` drops the leading space of the clauses in the no-member case (`JSON_OBJECT()`).
    s"JSON_OBJECT(${s"$membersSQL$nullSQL$returningSQL".trim})"
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): JsonObjectExpr = {
    val newMembers = newChildren.grouped(2).map { case Seq(k, v) =>
      (k, v)
    }.toSeq
    copy(members = newMembers)
  }
}

object JsonObjectExpr {
  /**
   * `JSON_OBJECT` returns JSON text, so RETURNING is restricted to a plain STRING (VARIANT is
   * deferred). `CharType` / `VarcharType` extend `StringType` but carry a length that `JSON_OBJECT`
   * does not enforce -- it serializes the fragment itself without a length-checking cast -- so they
   * are rejected: the parser normalizes a SQL `CHAR`/`VARCHAR` RETURNING to STRING before
   * construction, and this guards a raw `CharType`/`VarcharType` supplied by direct Catalyst
   * construction.
   */
  def isValidReturningType(dataType: DataType): Boolean = dataType match {
    case _: CharType | _: VarcharType => false
    case _: StringType => true
    case _ => false
  }

  /**
   * The nested JSON constructor a value would be spliced raw from, seen through a pass-through
   * `Collate`. `Collate` only annotates the string's collation and does not change the JSON text,
   * so `JSON_OBJECT('a' VALUE JSON_OBJECT('b' VALUE 1) COLLATE ...)` still splices the nested
   * object. A `Cast` is deliberately NOT seen through: an explicit `CAST(... AS STRING)` is the way
   * to cancel raw splicing and force the value to be quoted. Used by JSON_OBJECT's SQL rendering;
   * the parser uses `ImplicitlyFormattedAsJson.isLexicallySpliced`, and the builders use
   * `ImplicitlyFormattedAsJson.splicesThroughCollationCast` on resolved values.
   */
  def rawJsonValue(e: Expression): Option[ImplicitlyFormattedAsJson] = e match {
    case i: ImplicitlyFormattedAsJson if i.emitsImplicitJsonText => Some(i)
    case c: Collate => rawJsonValue(c.child)
    case _ => None
  }

  /**
   * Whether `dt` contains a spatial atomic (`GEOMETRY` / `GEOGRAPHY`) in a position that
   * `JacksonGenerator` would have to serialize. These are `AtomicType`s that
   * `JacksonUtils.verifyType` accepts but the JSON writer has no serializer for, so they must be
   * rejected at analysis. The traversal mirrors `verifyType`: it descends into struct fields, array
   * elements, and map *values* (map keys are written via `toString`, so a spatial key is fine) and
   * unwraps UDTs.
   */
  def containsUnsupportedJsonType(dt: DataType): Boolean = dt match {
    case _: GeometryType | _: GeographyType => true
    case st: StructType => st.exists(f => containsUnsupportedJsonType(f.dataType))
    case at: ArrayType => containsUnsupportedJsonType(at.elementType)
    case mt: MapType => containsUnsupportedJsonType(mt.valueType)
    case udt: UserDefinedType[_] => containsUnsupportedJsonType(udt.sqlType)
    case _ => false
  }
}
