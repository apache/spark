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

import scala.collection.mutable.{ArrayBuffer, BitSet}
import scala.util.control.NonFatal

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{ExpressionBuilder, Resolver, TypeCheckResult, TypeCoercion, TypeCoercionValidation, UnresolvedAttribute, UnresolvedExtractValue}
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry.{FUNC_ALIAS, FunctionBuilder}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.expressions.Cast._
import org.apache.spark.sql.catalyst.expressions.codegen._
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, LeafLike, UnaryLike}
import org.apache.spark.sql.catalyst.trees.TreePattern._
import org.apache.spark.sql.catalyst.types.PhysicalDataType
import org.apache.spark.sql.catalyst.util._
import org.apache.spark.sql.errors.{DataTypeErrors, QueryCompilationErrors}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.types.StringTypeNonCSAICollation
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.ArrayImplicits._

/**
 * Returns an Array containing the evaluation of all children expressions.
 */
@ExpressionDescription(
  usage = "_FUNC_(expr, ...) - Returns an array with the given elements.",
  arguments = """
    Arguments:
      * expr - An expression of any type to include as an array element. Zero or more
          expressions can be given, and they must share a common type.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1, 2, 3);
       [1,2,3]
  """,
  since = "1.1.0",
  group = "array_funcs")
case class CreateArray(children: Seq[Expression], useStringTypeWhenEmpty: Boolean)
  extends Expression with NoThrow {

  def this(children: Seq[Expression]) = {
    this(children, SQLConf.get.getConf(SQLConf.LEGACY_CREATE_EMPTY_COLLECTION_USING_STRING_TYPE))
  }

  override def foldable: Boolean = children.forall(_.foldable)

  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  override def stringArgs: Iterator[Any] = super.stringArgs.take(1)

  override def checkInputDataTypes(): TypeCheckResult = {
    TypeUtils.checkForSameTypeInputExpr(children.map(_.dataType), prettyName)
  }

  private val defaultElementType: DataType = {
    if (useStringTypeWhenEmpty) {
      StringType
    } else {
      NullType
    }
  }

  override def dataType: ArrayType = {
    ArrayType(
      TypeCoercion.findCommonTypeDifferentOnlyInNullFlags(children.map(_.dataType))
        .getOrElse(defaultElementType),
      containsNull = children.exists(_.nullable))
  }

  override def nullable: Boolean = false

  override def eval(input: InternalRow): Any = {
    new GenericArrayData(children.map(_.eval(input)).toArray)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val et = dataType.elementType
    val (allocation, assigns, arrayData) =
      GenArrayData.genCodeToCreateArrayData(ctx, et, children, "createArray")
    ev.copy(
      code = code"${allocation}${assigns}",
      value = JavaCode.variable(arrayData, dataType),
      isNull = FalseLiteral)
  }

  override def prettyName: String = "array"

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): CreateArray =
    copy(children = newChildren)
}

object CreateArray {
  def apply(children: Seq[Expression]): CreateArray = {
    new CreateArray(children)
  }
}

private [sql] object GenArrayData {
  /**
   * Return Java code pieces based on DataType and array size to allocate ArrayData class
   *
   * @param ctx a [[CodegenContext]]
   * @param elementType data type of underlying array elements
   * @param elementsExpr concatenated set of [[Expression]] for each element of an underlying array
   * @param functionName string to include in the error message
   * @return (array allocation, concatenated assignments to each array elements, arrayData name)
   */
  def genCodeToCreateArrayData(
      ctx: CodegenContext,
      elementType: DataType,
      elementsExpr: Seq[Expression],
      functionName: String): (String, String, String) = {
    val arrayDataName = ctx.freshName("arrayData")
    val numElements = s"${elementsExpr.length}L"

    val initialization = CodeGenerator.createArrayData(
      arrayDataName, elementType, numElements, s" $functionName failed.")

    val assignments = elementsExpr.zipWithIndex.map { case (expr, i) =>
      val eval = expr.genCode(ctx)
      val setArrayElement = CodeGenerator.setArrayElement(
        arrayDataName, elementType, i.toString, eval.value)

      val assignment = if (!expr.nullable) {
        setArrayElement
      } else {
        s"""
           |if (${eval.isNull}) {
           |  $arrayDataName.setNullAt($i);
           |} else {
           |  $setArrayElement
           |}
         """.stripMargin
      }
      s"""
         |${eval.code}
         |$assignment
       """.stripMargin
    }
    val assignmentString = ctx.splitExpressionsWithCurrentInputs(
      expressions = assignments,
      funcName = "apply",
      extraArguments = ("ArrayData", arrayDataName) :: Nil)

    (initialization, assignmentString, arrayDataName)
  }
}

/**
 * Returns a catalyst Map containing the evaluation of all children expressions as keys and values.
 * The children are a flatted sequence of kv pairs, e.g. (key1, value1, key2, value2, ...)
 */
@ExpressionDescription(
  usage = "_FUNC_(key0, value0, key1, value1, ...) - Creates a map with the given key/value pairs.",
  arguments = """
    Arguments:
      * keyN - An expression for the N-th map key. Keys must not be NULL and all keys must
          share a common type.
      * valueN - An expression for the value paired with keyN. All values must share a common
          type. Keys and values are supplied as alternating arguments, so the total number of
          arguments must be even.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(1.0, '2', 3.0, '4');
       {1.0:"2",3.0:"4"}
  """,
  since = "2.0.0",
  group = "map_funcs")
case class CreateMap(children: Seq[Expression], useStringTypeWhenEmpty: Boolean)
  extends Expression {

  def this(children: Seq[Expression]) = {
    this(children, SQLConf.get.getConf(SQLConf.LEGACY_CREATE_EMPTY_COLLECTION_USING_STRING_TYPE))
  }

  lazy val keys = children.indices.filter(_ % 2 == 0).map(children)
  lazy val values = children.indices.filter(_ % 2 != 0).map(children)

  private val defaultElementType: DataType = {
    if (useStringTypeWhenEmpty) {
      StringType
    } else {
      NullType
    }
  }

  override def foldable: Boolean = children.forall(_.foldable)

  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  override def stringArgs: Iterator[Any] = super.stringArgs.take(1)

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.size % 2 != 0) {
      throw QueryCompilationErrors.wrongNumArgsError(
        toSQLId(prettyName), Seq("2n (n > 0)"), children.length
      )
    } else if (!TypeCoercion.haveSameType(keys.map(_.dataType))) {
      DataTypeMismatch(
        errorSubClass = "CREATE_MAP_KEY_DIFF_TYPES",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName),
          "dataType" -> keys.map(key => toSQLType(key.dataType)).mkString("[", ", ", "]")
        )
      )
    } else if (!TypeCoercion.haveSameType(values.map(_.dataType))) {
      DataTypeMismatch(
        errorSubClass = "CREATE_MAP_VALUE_DIFF_TYPES",
        messageParameters = Map(
          "functionName" -> toSQLId(prettyName),
          "dataType" -> values.map(value => toSQLType(value.dataType)).mkString("[", ", ", "]")
        )
      )
    } else {
      TypeUtils.checkForMapKeyType(dataType.keyType)
    }
  }

  override lazy val dataType: MapType = {
    MapType(
      keyType = TypeCoercion.findCommonTypeDifferentOnlyInNullFlags(keys.map(_.dataType))
        .getOrElse(defaultElementType),
      valueType = TypeCoercion.findCommonTypeDifferentOnlyInNullFlags(values.map(_.dataType))
        .getOrElse(defaultElementType),
      valueContainsNull = values.exists(_.nullable))
  }

  override def nullable: Boolean = false

  private lazy val mapBuilder = new ArrayBasedMapBuilder(dataType.keyType, dataType.valueType)

  override def stateful: Boolean = true

  private def constantKeyArray: Option[ArrayData] = {
    if (keys.forall(_.isInstanceOf[Literal])) {
      ArrayBasedMapBuilder.tryBuildKeyArray(
        dataType.keyType, keys.length, keys.iterator.map(_.eval(EmptyRow)))
    } else {
      None
    }
  }

  override def eval(input: InternalRow): Any = doEval(input)

  @transient private lazy val doEval: InternalRow => MapData = {
    val valueExprs = values
    constantKeyArray match {
      case Some(keyArray) =>
        input => {
          val valueArray = new Array[Any](valueExprs.length)
          var i = 0
          while (i < valueExprs.length) {
            valueArray(i) = valueExprs(i).eval(input)
            i += 1
          }
          new ArrayBasedMapData(keyArray, new GenericArrayData(valueArray))
        }
      case None =>
        val keyExprs = keys
        val builder = mapBuilder
        input => {
          var i = 0
          while (i < keyExprs.length) {
            builder.put(keyExprs(i).eval(input), valueExprs(i).eval(input))
            i += 1
          }
          builder.build()
        }
    }
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val MapType(keyDt, valueDt, _) = dataType
    val constantKeys = constantKeyArray
    val (allocationKeyData, assignKeys, keyArrayData) = constantKeys match {
      case Some(keyArray) =>
        // Match the generated array layout so unsafe projections can copy primitive keys in bulk.
        val mapKeys = if (CodeGenerator.isPrimitiveType(keyDt) &&
            !UnsafeArrayData.shouldUseGenericArrayData(keyDt.defaultSize, keyArray.numElements())) {
          ArrayData.toArrayData(keyArray.toArray(keyDt)(PhysicalDataType(keyDt).tag))
        } else {
          keyArray
        }
        ("", "", ctx.addReferenceObj("mapKeys", mapKeys))
      case None => GenArrayData.genCodeToCreateArrayData(ctx, keyDt, keys, "createMap")
    }
    val (allocationValueData, assignValues, valueArrayData) =
      GenArrayData.genCodeToCreateArrayData(ctx, valueDt, values, "createMap")
    val createMap = if (constantKeys.isDefined) {
      s"new ${classOf[ArrayBasedMapData].getName}($keyArrayData, $valueArrayData)"
    } else {
      val builderTerm = ctx.addReferenceObj("mapBuilder", mapBuilder)
      s"$builderTerm.from($keyArrayData, $valueArrayData)"
    }
    val code =
      code"""
       $allocationKeyData
       $assignKeys
       $allocationValueData
       $assignValues
       final MapData ${ev.value} = $createMap;
      """
    ev.copy(code = code, isNull = FalseLiteral)
  }

  override def prettyName: String = "map"

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): CreateMap =
    copy(children = newChildren)

  final override val nodePatterns: Seq[TreePattern] = Seq(CREATE_MAP)
}

object CreateMap {
  def apply(children: Seq[Expression]): CreateMap = {
    new CreateMap(children)
  }
}

/**
 * Returns a catalyst Map containing the two arrays in children expressions as keys and values.
 */
@ExpressionDescription(
  usage = """
    _FUNC_(keys, values) - Creates a map with a pair of the given key/value arrays. All elements
      in keys should not be null""",
  arguments = """
    Arguments:
      * keys - The array providing the keys of the map.
        An expression that evaluates to an array.
      * values - The array providing the values of the map.
        An expression that evaluates to an array.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(array(1.0, 3.0), array('2', '4'));
       {1.0:"2",3.0:"4"}
  """,
  since = "2.4.0",
  group = "map_funcs")
case class MapFromArrays(left: Expression, right: Expression)
  extends BinaryExpression with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true
  override def inputTypes: Seq[AbstractDataType] = Seq(ArrayType, ArrayType)

  override def checkInputDataTypes(): TypeCheckResult = {
    val defaultCheck = super.checkInputDataTypes()
    if (defaultCheck.isFailure) {
      defaultCheck
    } else {
      val keyType = left.dataType.asInstanceOf[ArrayType].elementType
      TypeUtils.checkForMapKeyType(keyType)
    }
  }

  override def dataType: MapType = {
    MapType(
      keyType = left.dataType.asInstanceOf[ArrayType].elementType,
      valueType = right.dataType.asInstanceOf[ArrayType].elementType,
      valueContainsNull = right.dataType.asInstanceOf[ArrayType].containsNull)
  }

  override def stateful: Boolean = true

  private lazy val mapBuilder = new ArrayBasedMapBuilder(dataType.keyType, dataType.valueType)

  override def nullSafeEval(keyArray: Any, valueArray: Any): Any = {
    val keyArrayData = keyArray.asInstanceOf[ArrayData]
    val valueArrayData = valueArray.asInstanceOf[ArrayData]
    mapBuilder.from(keyArrayData.copy(), valueArrayData.copy())
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    nullSafeCodeGen(ctx, ev, (keyArrayData, valueArrayData) => {
      val builderTerm = ctx.addReferenceObj("mapBuilder", mapBuilder)
      s"${ev.value} = $builderTerm.from($keyArrayData.copy(), $valueArrayData.copy());"
    })
  }

  override def prettyName: String = "map_from_arrays"

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): MapFromArrays =
    copy(left = newLeft, right = newRight)

  final override val nodePatterns: Seq[TreePattern] = Seq(MAP_FROM_ARRAYS)
}

/**
 * An expression representing a not yet available attribute name. This expression is unevaluable
 * and as its name suggests it is a temporary place holder until we're able to determine the
 * actual attribute name.
 */
case object NamePlaceholder extends LeafExpression with Unevaluable {
  override lazy val resolved: Boolean = false
  override def nullable: Boolean = false
  override def dataType: DataType = StringType
  override def prettyName: String = "NamePlaceholder"
  override def toString: String = prettyName
}

/**
 * Returns a Row containing the evaluation of all children expressions.
 */
object CreateStruct {
  /**
   * Returns a named struct with generated names or using the names when available.
   * It should not be used for `struct` expressions or functions explicitly called
   * by users.
   */
  def apply(children: Seq[Expression]): CreateNamedStruct = {
    CreateNamedStruct(children.zipWithIndex.flatMap {
      // For multi-part column name like `struct(a.b.c)`, it may be resolved into:
      //   1. Attribute if `a.b.c` is simply a qualified column name.
      //   2. GetStructField if `a.b` refers to a struct-type column.
      //   3. GetArrayStructFields if `a.b` refers to a array-of-struct-type column.
      //   4. GetMapValue if `a.b` refers to a map-type column.
      // We should always use the last part of the column name (`c` in the above example) as the
      // alias name inside CreateNamedStruct.
      case (u: UnresolvedAttribute, _) => Seq(Literal(u.nameParts.last), u)
      case (u @ UnresolvedExtractValue(_, e: Literal), _) if e.dataType.isInstanceOf[StringType] =>
        Seq(e, u)
      case (a: Alias, _) => Seq(Literal(a.name), a)
      case (e: NamedExpression, _) if e.resolved => Seq(Literal(e.name), e)
      case (e: NamedExpression, _) => Seq(NamePlaceholder, e)
      case (g @ GetStructField(_, _, Some(name)), _) => Seq(Literal(name), g)
      case (e, index) => Seq(Literal(s"col${index + 1}"), e)
    })
  }

  /**
   * Returns a named struct with a pretty SQL name. It will show the pretty SQL string
   * in its output column name as if `struct(...)` was called. Should be
   * used for `struct` expressions or functions explicitly called by users.
   */
  def create(children: Seq[Expression]): CreateNamedStruct = {
    val expr = CreateStruct(children)
    expr.setTagValue(FUNC_ALIAS, "struct")
    expr
  }

  /**
   * Entry to use in the function registry.
   */
  val registryEntry: (String, (ExpressionInfo, FunctionBuilder)) = {
    val info: ExpressionInfo = new ExpressionInfo(
      classOf[CreateNamedStruct].getCanonicalName,
      null,
      "struct",
      "_FUNC_(col1, col2, col3, ...) - Creates a struct with the given field values.",
      """
        |    Arguments:
        |      * colN - The field values of the struct. There can be zero or more of them,
        |          each an expression of any type. Field names are assigned as `colN` by
        |          default unless the value is a named expression.
        |  """.stripMargin,
      """
        |    Examples:
        |      > SELECT _FUNC_(1, 2, 3);
        |       {"col1":1,"col2":2,"col3":3}
        |  """.stripMargin,
      "",
      "struct_funcs",
      "1.4.0",
      "",
      "built-in")
    ("struct", (info, this.create))
  }
}

/**
 * Creates a struct with the given field names and values
 *
 * @param children Seq(name1, val1, name2, val2, ...)
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(name1, val1, name2, val2, ...) - Creates a struct with the given field names and values.",
  arguments = """
    Arguments:
      * nameN - A STRING literal giving the name of the N-th struct field. It must not be NULL.
      * valN - An expression of any type providing the value for the field named nameN. Names
          and values are supplied as alternating arguments, so the total number of arguments
          must be even.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_("a", 1, "b", 2, "c", 3);
       {"a":1,"b":2,"c":3}
  """,
  since = "1.5.0",
  group = "struct_funcs")
// scalastyle:on line.size.limit
case class CreateNamedStruct(children: Seq[Expression]) extends Expression with NoThrow {
  lazy val (nameExprs, valExprs) = children.grouped(2).map {
    case Seq(name, value) => (name, value)
  }.toList.unzip

  lazy val names = nameExprs.map(_.eval(EmptyRow))

  override def nullable: Boolean = false

  override def foldable: Boolean = valExprs.forall(_.foldable)

  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)

  final override val nodePatterns: Seq[TreePattern] = Seq(CREATE_NAMED_STRUCT)

  override lazy val dataType: StructType = {
    val fields = names.zip(valExprs).map {
      case (name, expr) =>
        val metadata = expr match {
          case ne: NamedExpression => ne.metadata
          case gsf: GetStructField => gsf.metadata
          // A field that is known not to be NULL keeps the metadata of the field it reads.
          case KnownNotNull(gsf: GetStructField) => gsf.metadata
          case _ => Metadata.empty
        }
        // A null field name is invalid input (checkInputDataTypes flags it as UNEXPECTED_NULL),
        // but dataType is evaluated eagerly by the encoder before type checking; keep it null-safe
        // and preserve the null name rather than throwing a NullPointerException (SPARK-57736).
        StructField(if (name == null) null else name.toString, expr.dataType, expr.nullable,
          metadata)
    }
    StructType(fields)
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.size % 2 != 0) {
      throw QueryCompilationErrors.wrongNumArgsError(
        toSQLId(prettyName), Seq("2n (n > 0)"), children.length
      )
    } else {
      val invalidNames = nameExprs.filterNot(e => e.foldable && e.dataType.isInstanceOf[StringType])
      if (invalidNames.nonEmpty) {
        DataTypeMismatch(
          errorSubClass = "CREATE_NAMED_STRUCT_WITHOUT_FOLDABLE_STRING",
          messageParameters = Map(
            "inputExprs" -> invalidNames.map(toSQLExpr(_)).mkString("[", ", ", "]")
          )
        )
      } else if (!names.contains(null)) {
        TypeCheckResult.TypeCheckSuccess
      } else {
        DataTypeMismatch(
          errorSubClass = "UNEXPECTED_NULL",
          messageParameters = Map(
            "exprName" -> nameExprs.map(toSQLExpr).mkString("[", ", ", "]")
          )
        )
      }
    }
  }

  /**
   * Returns Aliased [[Expression]]s that could be used to construct a flattened version of this
   * StructType.
   */
  def flatten: Seq[NamedExpression] = valExprs.zip(names).map {
    case (v, n) => Alias(v, n.toString)()
  }

  override def eval(input: InternalRow): Any = {
    InternalRow(valExprs.map(_.eval(input)): _*)
  }

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val rowClass = classOf[GenericInternalRow].getName
    val values = ctx.freshName("values")
    val valCodes = valExprs.zipWithIndex.map { case (e, i) =>
      val eval = e.genCode(ctx)
      s"""
         |${eval.code}
         |if (${eval.isNull}) {
         |  $values[$i] = null;
         |} else {
         |  $values[$i] = ${eval.value};
         |}
       """.stripMargin
    }
    val valuesCode = ctx.splitExpressionsWithSources(
      pieces = valCodes.zip(valExprs.map(Seq(_))),
      funcName = "createNamedStruct",
      extraArguments = "Object[]" -> values :: Nil)

    ev.copy(code =
      code"""
         |Object[] $values = new Object[${valExprs.size}];
         |$valuesCode
         |final InternalRow ${ev.value} = new $rowClass($values);
         |$values = null;
       """.stripMargin, isNull = FalseLiteral)
  }

  // There is an alias set at `CreateStruct.create`. If there is an alias,
  // this is the struct function explicitly called by a user and we should
  // respect it in the SQL string as `struct(...)`.
  override def prettyName: String = getTagValue(FUNC_ALIAS).getOrElse("named_struct")

  override def sql: String = getTagValue(FUNC_ALIAS).map { alias =>
    val childrenSQL = children.indices.filter(_ % 2 == 1).map(children(_).sql).mkString(", ")
    s"$alias($childrenSQL)"
  }.getOrElse(super.sql)

  override protected def withNewChildrenInternal(
    newChildren: IndexedSeq[Expression]): CreateNamedStruct = copy(children = newChildren)
}

/**
 * Creates an OBJECT from alternating attribute names and values, with the same layout as
 * [[CreateNamedStruct]].
 *
 * `caseSensitive` is the case sensitivity of the session that builds the expression. It is kept
 * here so that copying a resolved expression in another session does not validate the names again
 * under that session's setting.
 */
case class CreateSqlObject(
    children: Seq[Expression],
    caseSensitive: Boolean = SQLConf.get.caseSensitiveAnalysis)
  extends Expression with NoThrow {

  @transient private lazy val struct: CreateNamedStruct = CreateNamedStruct(children)

  /** The value of each attribute, in order. */
  def valExprs: Seq[Expression] = struct.valExprs

  override def nullable: Boolean = false
  override def foldable: Boolean = children.size % 2 == 0 && struct.foldable
  override def contextIndependentFoldable: Boolean = children.forall(_.contextIndependentFoldable)
  override def prettyName: String = "object"
  override protected def stringArgs: Iterator[Any] = Iterator(children)

  // `caseSensitive` only decides which names are accepted, not the value.
  override lazy val canonicalized: Expression =
    CreateSqlObject(children.map(_.canonicalized), caseSensitive = true)

  override lazy val dataType: SqlObjectType = {
    // The analyzer can ask for a type before its children or names have been validated.
    val names = children.indices.filter(_ % 2 == 0).map(children)
    if (children.size % 2 != 0 || !children.forall(_.resolved) ||
        !names.forall(e => e.foldable && e.dataType.isInstanceOf[StringType] &&
          e.eval(EmptyRow) != null)) {
      SqlObjectType(Array.empty[StructField])
    } else {
      val fields = struct.dataType.fields
      // The type itself rejects these names. `checkInputDataTypes` reports them.
      if (fields.exists(_.name.isEmpty) || fields.map(_.name).distinct.length != fields.length) {
        SqlObjectType(Array.empty[StructField])
      } else {
        SqlObjectType(fields)
      }
    }
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    if (children.size % 2 != 0) {
      throw QueryCompilationErrors.wrongNumArgsError(
        toSQLId(prettyName), Seq("2n (n >= 0)"), children.length)
    }
    val result = struct.checkInputDataTypes()
    if (result.isSuccess) {
      // Building the type rejects empty and repeated names. The errors take their query context
      // from the current origin, which can be that of an enclosing operator.
      CurrentOrigin.withOrigin(origin) {
        SqlObjectType(struct.dataType.fields).checkAttributeNames(caseSensitive)
      }
    }
    result
  }

  override def eval(input: InternalRow): Any = struct.eval(input)

  override def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    struct.doGenCode(ctx, ev)

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): CreateSqlObject = copy(children = newChildren)
}

/**
 * Builds the OBJECT constructor. The feature flag is checked here, when a call is resolved, and
 * not in [[CreateSqlObject]], so that copying a resolved expression does not depend on the active
 * session.
 */
@ExpressionDescription(
  usage = "_FUNC_(name1, value1, ...) - Creates an object with the given names and values.",
  arguments = """
    Arguments:
      * nameN - A non-null, nonempty foldable STRING expression naming the attribute. Names must
          be unique; names that differ only in case count as the same unless
          spark.sql.caseSensitive is true.
      * valueN - An expression of any type providing the attribute value. Values may instead be
          given as `valueN AS identN`, where identN is an identifier, not a STRING expression,
          and must then be given that way for every argument; identN follows the same
          uniqueness rule as nameN. With no arguments, the function returns an empty object.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('a', 1, 'b', 2);
       {"a":1,"b":2}
      > SELECT _FUNC_(1 AS a, 2 AS b);
       {"a":1,"b":2}
  """,
  note = """
    It requires spark.sql.objectType.enabled=true.
  """,
  since = "4.5.0",
  group = "struct_funcs")
object CreateSqlObjectExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    DataTypeErrors.checkObjectTypeEnabled()
    CreateSqlObject(expressions)
  }
}

/**
 * Gives the struct `child` the type `objectType`, which has the same fields and the same row
 * layout. The encoder of an OBJECT uses it to serialize a Row. It does not check whether the OBJECT
 * type is enabled, so that existing values can be read while it is disabled.
 */
case class CreateObjectValue(child: Expression, objectType: SqlObjectType)
  extends UnaryExpression with NonSQLExpression {

  override def dataType: DataType = objectType

  override def eval(input: InternalRow): Any = child.eval(input)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    defineCodeGen(ctx, ev, c => c)

  override protected def withNewChildInternal(
      newChild: Expression): CreateObjectValue = copy(child = newChild)
}

/**
 * Gives the struct `child` the OBJECT type with the names, types and nullability of its fields.
 * The type follows `child`, unlike that of [[CreateObjectValue]], so it stays correct when the
 * analyzer changes the input of a function such as `object_pick` after the call is built. For
 * example, a default collation changes the type of a string, and ROLLUP makes a field nullable.
 *
 * @param metadata the metadata of each attribute, as a struct does not keep that of every value.
 */
case class StructToObject(child: Expression, metadata: Seq[Metadata])
  extends UnaryExpression with NonSQLExpression {

  override lazy val dataType: DataType = {
    val fields = child.dataType.asInstanceOf[StructType].fields
    SqlObjectType(fields.zip(metadata).map { case (field, m) => field.copy(metadata = m) })
  }

  override def eval(input: InternalRow): Any = child.eval(input)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode =
    defineCodeGen(ctx, ev, c => c)

  override protected def withNewChildInternal(newChild: Expression): StructToObject =
    copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(object, key, value [, updateFlag]) - Appends or updates an object attribute.",
  arguments = """
    Arguments:
      * object - An OBJECT expression.
      * key - A non-null, nonempty foldable STRING expression naming the attribute. It matches
          an attribute whose name differs only in case unless spark.sql.caseSensitive is true,
          and a key that matches more than one attribute is an error.
      * value - An expression providing the attribute value.
      * updateFlag - An optional non-null foldable BOOLEAN expression. When true, an existing
          attribute is updated in place and keeps its position, original name and metadata; a
          value of another type is cast to the attribute's type, following
          spark.sql.ansi.enabled. When false or omitted, an existing attribute is an error.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(object('a', 1), 'b', 2);
       {"a":1,"b":2}
      > SELECT _FUNC_(object('a', 1), 'a', 2, true);
       {"a":2}
  """,
  note = """
    It requires spark.sql.objectType.enabled=true.
  """,
  since = "4.5.0",
  group = "struct_funcs")
object ObjectAppendExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    DataTypeErrors.checkObjectTypeEnabled()
    if (expressions.length != 3 && expressions.length != 4) {
      throw QueryCompilationErrors.wrongNumArgsError(
        funcName, Seq(3, 4), expressions.length)
    }

    val input = expressions.head
    val objectType = ObjectAttributes.inputType(funcName, input)
    val key = ObjectAttributes.key(funcName, expressions(1), position = 2)
    val updateExisting = expressions.lift(3).exists { updateExpr =>
      updateExpr.dataType match {
        case NullType =>
          throw QueryCompilationErrors.unexpectedNullError("updateFlag", updateExpr)
        case BooleanType if !updateExpr.foldable =>
          throw QueryCompilationErrors.nonFoldableArgumentError(
            funcName, "updateFlag", updateExpr.dataType)
        case BooleanType =>
          val value = try updateExpr.eval(EmptyRow) catch {
            case NonFatal(e) =>
              throw QueryCompilationErrors.cannotEvaluateParameterError(
                funcName, "updateFlag", updateExpr, e)
          }
          if (value == null) {
            throw QueryCompilationErrors.unexpectedNullError("updateFlag", updateExpr)
          }
          value.asInstanceOf[Boolean]
        case _ =>
          throw QueryCompilationErrors.unexpectedInputDataTypeError(
            funcName, 4, BooleanType, updateExpr)
      }
    }
    if (key.isEmpty) {
      throw DataTypeErrors.objectEmptyAttributeNameError(objectType.fields.length + 1, objectType)
    }

    val value = expressions(2)
    val resolver = SQLConf.get.resolver
    val matches = objectType.fields.zipWithIndex.filter { case (f, _) =>
      resolver(f.name, key)
    }
    val existingOrdinal = matches.length match {
      case 0 => -1
      case 1 => matches.head._2
      case n =>
        throw QueryCompilationErrors.ambiguousReferenceToFieldsError(key, n)
    }
    val isAppend = existingOrdinal < 0
    if (!isAppend && !updateExisting) {
      throw DataTypeErrors.objectDuplicateAttributeError(key, objectType)
    }
    val resultFields = if (isAppend) {
      objectType.fields.toIndexedSeq :+ StructField(key, value.dataType, value.nullable)
    } else {
      objectType.fields.toIndexedSeq
    }

    val replacement = With(input) { case Seq(inputRef) =>
      val existing = objectType.fields.toIndexedSeq.zipWithIndex.map { case (field, ordinal) =>
        val current = GetStructField(KnownNotNull(inputRef), ordinal, Some(field.name))
        if (ordinal == existingOrdinal) {
          ObjectAttributeCast(value, current, Some(SQLConf.get.sessionLocalTimeZone),
            EvalMode.fromSQLConf(SQLConf.get),
            SQLConf.get.getConf(SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET))
        } else {
          current
        }
      }
      val values = if (isAppend) existing :+ value else existing
      val result = CreateNamedStruct(resultFields.zip(values).flatMap {
        case (field, fieldValue) => Seq(Literal(field.name), fieldValue)
      })
      val guarded = CaseWhen(Seq(IsNotNull(inputRef) -> result))
      StructToObject(guarded, resultFields.map(_.metadata))
    }
    ObjectAppend(expressions, RowValueReadInPlace.forInput(input, replacement))
  }
}

/**
 * Casts `value`, the new value of an attribute that `object_append` updates, to the type of
 * `attribute`, its current value. A value that differs from it only in nested nullability is not
 * cast. Any other value is cast to the exact type, or to the type with nullable nested fields
 * when the cast to the exact type fails its type check and that one passes. That happens when the
 * value can hold a nested NULL where the type cannot, or when a nested field cast can produce
 * NULL, as a STRING element cast to INT does in LEGACY mode.
 *
 * `attribute` is only read for its type. The type is decided again whenever a child changes, as the
 * analyzer can change both types after `object_append` is resolved: a default collation changes a
 * string, and ROLLUP, CUBE and GROUPING SETS make nested fields nullable. The time zone and
 * `evalMode` stay those of the session that resolved the call, like the ones of a [[Cast]]. So does
 * `variantToNonNullable`, the value of `spark.sql.legacy.variant.allowCastToNonNullableTarget`,
 * which decides whether the cast of a VARIANT to the exact type passes its type check.
 */
case class ObjectAttributeCast(
    value: Expression,
    attribute: Expression,
    timeZoneId: Option[String],
    evalMode: EvalMode.Value,
    variantToNonNullable: Boolean)
  extends BinaryExpression with RuntimeReplaceable {

  override def left: Expression = value
  override def right: Expression = attribute

  // An error of the cast at runtime points to the call of `object_append`.
  override lazy val replacement: Expression = CurrentOrigin.withOrigin(origin) {
    val attributeType = attribute.dataType
    if (value.dataType.asNullable == attributeType.asNullable) {
      value
    } else {
      val strict = Cast(value, attributeType, timeZoneId, evalMode)
      val relaxed = Cast(value, attributeType.asNullable, timeZoneId, evalMode)
      // If neither is valid, the strict cast reports the error.
      if (check(strict).isFailure && check(relaxed).isSuccess) {
        relaxed
      } else {
        strict
      }
    }
  }

  override def checkInputDataTypes(): TypeCheckResult = check(replacement)

  /**
   * The type check of `e` with `spark.sql.legacy.variant.allowCastToNonNullableTarget` set to
   * `variantToNonNullable`, its value in the session that resolved the call. Any other setting
   * the check reads comes from the active session.
   */
  private def check(e: Expression): TypeCheckResult = {
    val key = SQLConf.LEGACY_VARIANT_CAST_ALLOW_NON_NULLABLE_TARGET
    val conf = SQLConf.get
    if (conf.getConf(key) == variantToNonNullable) {
      e.checkInputDataTypes()
    } else {
      SQLConf.withExistingConf(conf.copy(key -> variantToNonNullable))(e.checkInputDataTypes())
    }
  }

  // An error names the value as it is written in the query, like that of an implicit cast.
  override def sql: String = value.sql

  override protected def withNewChildrenInternal(
      newLeft: Expression, newRight: Expression): ObjectAttributeCast =
    copy(value = newLeft, attribute = newRight)
}

/**
 * Appends a new attribute to an OBJECT or updates an existing attribute in place.
 */
case class ObjectAppend(
    arguments: Seq[Expression],
    replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  override def prettyName: String = "object_append"

  override def parameters: Seq[Expression] = arguments

  override protected def withNewChildInternal(newChild: Expression): ObjectAppend =
    copy(replacement = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(object, key1 [, key2, ...]) - Returns an object with the attributes of `object` that
      the keys name, in key order, each keeping its name, type and metadata. Returns NULL if
      `object` is NULL.
  """,
  arguments = """
    Arguments:
      * object - An OBJECT expression.
      * keyN - A non-null, nonempty foldable STRING expression naming an attribute to project.
          Each key must match exactly one attribute, and the keys must name distinct attributes.
          A key matches an attribute name regardless of case unless spark.sql.caseSensitive is
          true.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(object('a', 1, 'b', 2), 'b', 'a');
       {"b":2,"a":1}
  """,
  note = """
    It requires spark.sql.objectType.enabled=true.
  """,
  since = "4.5.0",
  group = "struct_funcs")
object ObjectPickExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    DataTypeErrors.checkObjectTypeEnabled()
    if (expressions.length < 2) {
      throw QueryCompilationErrors.wrongNumArgsError(
        funcName, Seq("2 or more"), expressions.length)
    }

    val input = expressions.head
    val objectType = ObjectAttributes.inputType(funcName, input)
    val ordinals = ObjectAttributes.resolve(funcName, objectType, expressions.tail).map(_._2)
    // Rejects keys that name the same attribute twice.
    SqlObjectType(ordinals.map(objectType.fields(_)).toArray)
    ObjectPick(input, expressions.tail, ObjectAttributes.project(input, objectType, ordinals))
  }
}

/**
 * Projects selected attributes of an OBJECT in key order.
 */
case class ObjectPick(
    input: Expression,
    keys: Seq[Expression],
    replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  override def prettyName: String = "object_pick"

  override def parameters: Seq[Expression] = input +: keys

  override protected def withNewChildInternal(newChild: Expression): ObjectPick =
    copy(replacement = newChild)
}

@ExpressionDescription(
  usage = """
    _FUNC_(object, key1 [, key2, ...]) - Returns an object with the attributes of `object` that
      the keys do not name, in their order, each keeping its name, type and metadata. Returns
      NULL if `object` is NULL.
  """,
  arguments = """
    Arguments:
      * object - An OBJECT expression.
      * keyN - A non-null, nonempty foldable STRING expression naming an attribute to remove.
          Each key must match exactly one attribute, and the keys must name distinct attributes.
          A key matches an attribute name regardless of case unless spark.sql.caseSensitive is
          true. If the keys name all attributes, the result is an empty object.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(object('a', 1, 'b', 2, 'c', 3), 'b');
       {"a":1,"c":3}
      > SELECT _FUNC_(object('a', 1, 'b', 2, 'c', 3), 'c', 'a');
       {"b":2}
  """,
  note = """
    It requires spark.sql.objectType.enabled=true.
  """,
  since = "4.5.0",
  group = "struct_funcs")
object ObjectDeleteExpressionBuilder extends ExpressionBuilder {
  override def build(funcName: String, expressions: Seq[Expression]): Expression = {
    DataTypeErrors.checkObjectTypeEnabled()
    if (expressions.length < 2) {
      throw QueryCompilationErrors.wrongNumArgsError(
        funcName, Seq("2 or more"), expressions.length)
    }

    val input = expressions.head
    val objectType = ObjectAttributes.inputType(funcName, input)
    val deleted = BitSet.empty
    ObjectAttributes.resolve(funcName, objectType, expressions.tail).foreach {
      case (key, ordinal) =>
        if (!deleted.add(ordinal)) {
          throw QueryCompilationErrors.duplicateKeyError(key)
        }
    }
    val kept = objectType.fields.indices.filterNot(deleted.contains)
    ObjectDelete(input, expressions.tail, ObjectAttributes.project(input, objectType, kept))
  }
}

/**
 * Removes attributes from an OBJECT.
 */
case class ObjectDelete(
    input: Expression,
    keys: Seq[Expression],
    replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  override def prettyName: String = "object_delete"

  override def parameters: Seq[Expression] = input +: keys

  override protected def withNewChildInternal(newChild: Expression): ObjectDelete =
    copy(replacement = newChild)
}

/**
 * Checks the arguments of the functions that take an OBJECT and the names of its attributes, and
 * projects an OBJECT to some of its attributes.
 */
private object ObjectAttributes {
  /** The type of the first argument `input`, which must be an OBJECT. */
  def inputType(funcName: String, input: Expression): SqlObjectType = input.dataType match {
    case objectType: SqlObjectType => objectType
    case _ =>
      // Any OBJECT is accepted, so the message names the type without its attributes.
      throw QueryCompilationErrors.unexpectedInputTypeNameError(funcName, 1, "\"OBJECT\"", input)
  }

  /** The value of the argument `keyExpr` at the 1-based `position`: a foldable, non-null STRING. */
  def key(funcName: String, keyExpr: Expression, position: Int): String = keyExpr.dataType match {
    case NullType =>
      throw QueryCompilationErrors.unexpectedNullError("key", keyExpr)
    case _: StringType if !keyExpr.foldable =>
      throw QueryCompilationErrors.nonFoldableArgumentError(funcName, "key", keyExpr.dataType)
    case _: StringType =>
      val value = try keyExpr.eval(EmptyRow) catch {
        case NonFatal(e) =>
          throw QueryCompilationErrors.cannotEvaluateParameterError(funcName, "key", keyExpr, e)
      }
      if (value == null) {
        throw QueryCompilationErrors.unexpectedNullError("key", keyExpr)
      }
      value.toString
    case _ =>
      throw QueryCompilationErrors.unexpectedInputDataTypeError(
        funcName, position, StringType, keyExpr)
  }

  /**
   * The values of `keys`, the arguments after the OBJECT, each with the ordinal of the attribute
   * that it names. Several keys can name the same attribute.
   */
  def resolve(
      funcName: String,
      objectType: SqlObjectType,
      keys: Seq[Expression]): Seq[(String, Int)] = {
    val resolver = SQLConf.get.resolver
    keys.zipWithIndex.map { case (keyExpr, keyIndex) =>
      val name = key(funcName, keyExpr, position = keyIndex + 2)
      // Resolves the key the same way as a field access by name, with the same errors.
      val ordinal = ExtractValue.findField(objectType.fields, name, resolver)
        .fold[Int](identity, error => throw error)
      (name, ordinal)
    }
  }

  /** The attributes of `input` at `ordinals`, in that order, or NULL if `input` is NULL. */
  def project(input: Expression, objectType: SqlObjectType, ordinals: Seq[Int]): Expression = {
    val replacement = With(input) { case Seq(inputRef) =>
      val projected = CreateNamedStruct(ordinals.flatMap { ordinal =>
        val name = objectType.fields(ordinal).name
        Seq(Literal(name), GetStructField(KnownNotNull(inputRef), ordinal, Some(name)))
      })
      // A single-branch CASE WHEN has no ELSE, so it is NULL for a NULL input, and its type is
      // recomputed when the analyzer rebuilds `projected`.
      val guarded = CaseWhen(Seq(IsNotNull(inputRef) -> projected))
      StructToObject(guarded, ordinals.map(objectType.fields(_).metadata))
    }
    RowValueReadInPlace.forInput(input, replacement)
  }
}

/**
 * Creates a map after splitting the input text into key/value pairs using delimiters
 */
// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = "_FUNC_(text[, pairDelim[, keyValueDelim]]) - Creates a map after splitting the text into key/value pairs using delimiters. Default delimiters are ',' for `pairDelim` and ':' for `keyValueDelim`. Both `pairDelim` and `keyValueDelim` are treated as regular expressions.",
  arguments = """
    Arguments:
      * text - The text to split into key/value pairs.
        An expression that evaluates to a string.
      * pairDelim - The delimiter regular expression separating pairs, defaults to ','.
        An expression that evaluates to a string.
      * keyValueDelim - The delimiter regular expression separating key and value, defaults to ':'.
        An expression that evaluates to a string.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('a:1,b:2,c:3', ',', ':');
       {"a":"1","b":"2","c":"3"}
      > SELECT _FUNC_('a');
       {"a":null}
  """,
  since = "2.0.1",
  group = "map_funcs")
// scalastyle:on line.size.limit
case class StringToMap(text: Expression, pairDelim: Expression, keyValueDelim: Expression)
  extends TernaryExpression with ExpectsInputTypes {
  override def nullIntolerant: Boolean = true
  def this(child: Expression, pairDelim: Expression) = {
    this(child, pairDelim, Literal.create(":", StringType))
  }

  def this(child: Expression) = {
    this(
      child,
      Literal.create(",", StringType),
      Literal.create(":", StringType))
  }

  override def stateful: Boolean = true

  override def first: Expression = text
  override def second: Expression = pairDelim
  override def third: Expression = keyValueDelim

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeNonCSAICollation, StringTypeNonCSAICollation, StringTypeNonCSAICollation)

  // The entries are split out of the input, so they do not carry its CHAR(n)/VARCHAR(n) length
  // constraint. ImplicitTypeCasts promotes CHAR/VARCHAR to STRING at this ExpectsInputTypes site.
  private lazy val entryType: DataType =
    first.dataType

  override def dataType: DataType = MapType(entryType, entryType)

  private lazy val mapBuilder = new ArrayBasedMapBuilder(entryType, entryType)

  private final lazy val collationId: Int = text.dataType.asInstanceOf[StringType].collationId

  private lazy val legacySplitTruncate =
    SQLConf.get.getConf(SQLConf.LEGACY_TRUNCATE_FOR_EMPTY_REGEX_SPLIT)

  override def nullSafeEval(
      inputString: Any,
      stringDelimiter: Any,
      keyValueDelimiter: Any): Any = {
    val keyValues = CollationAwareUTF8String.splitSQL(inputString.asInstanceOf[UTF8String],
      stringDelimiter.asInstanceOf[UTF8String], -1, collationId, legacySplitTruncate)
    val keyValueDelimiterUTF8String = keyValueDelimiter.asInstanceOf[UTF8String]

    var i = 0
    while (i < keyValues.length) {
      val keyValueArray = CollationAwareUTF8String.splitSQL(
        keyValues(i), keyValueDelimiterUTF8String, 2, collationId, legacySplitTruncate)
      val key = keyValueArray(0)
      val value = if (keyValueArray.length < 2) null else keyValueArray(1)
      mapBuilder.put(key, value)
      i += 1
    }
    mapBuilder.build()
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val builderTerm = ctx.addReferenceObj("mapBuilder", mapBuilder)
    val keyValues = ctx.freshName("kvs")

    nullSafeCodeGen(ctx, ev, (text, pd, kvd) =>
      s"""
         |UTF8String[] $keyValues =
         |  CollationAwareUTF8String.splitSQL($text, $pd, -1, $collationId, $legacySplitTruncate);
         |for(UTF8String kvEntry: $keyValues) {
         |  UTF8String[] kv = CollationAwareUTF8String.splitSQL(
         |    kvEntry, $kvd, 2, $collationId, $legacySplitTruncate);
         |  $builderTerm.put(kv[0], kv.length == 2 ? kv[1] : null);
         |}
         |${ev.value} = $builderTerm.build();
         |""".stripMargin
    )
  }

  override def prettyName: String = "str_to_map"

  override protected def withNewChildrenInternal(
      newFirst: Expression, newSecond: Expression, newThird: Expression): Expression = copy(
    text = newFirst,
    pairDelim = newSecond,
    keyValueDelim = newThird
  )
}

/**
 * Represents an operation to be applied to the fields of a struct.
 */
trait StructFieldsOperation extends Expression with Unevaluable {

  val resolver: Resolver = SQLConf.get.resolver

  override def dataType: DataType = throw SparkException.internalError(
    "StructFieldsOperation.dataType should not be called.")

  override def nullable: Boolean = throw SparkException.internalError(
    "StructFieldsOperation.nullable should not be called.")

}

/**
 * Add or replace a field by name.
 *
 * We extend [[Unevaluable]] here to ensure that [[UpdateFields]] can include it as part of its
 * children, and thereby enable the analyzer to resolve and transform valExpr as necessary.
 */
case class WithField(name: String, valExpr: Expression)
  extends StructFieldsOperation with UnaryLike[Expression] {

  override def child: Expression = valExpr

  override def prettyName: String = "WithField"

  override protected def withNewChildInternal(newChild: Expression): WithField =
    copy(valExpr = newChild)
}

/**
 * Drop a field by name.
 */
case class DropField(name: String) extends StructFieldsOperation with LeafLike[Expression]

/**
 * Updates the current value of a field without duplicating the parent struct expression.
 */
case class UpdateNestedField(name: String, fieldOps: Seq[StructFieldsOperation])
  extends StructFieldsOperation {

  override def children: Seq[Expression] = fieldOps

  override def prettyName: String = "WithField"

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): Expression =
    copy(fieldOps = newChildren.map(_.asInstanceOf[StructFieldsOperation]))
}

/**
 * Builds a struct from fields copied from `structExpr` and values computed by `updatedValues`.
 *
 * `outputOrdinals` describes each output position. A nonnegative entry copies that field from
 * `structExpr`; a negative entry evaluates the next expression in `updatedValues`. Storing copied
 * fields as ordinals avoids adding a `GetStructField` child for every copied field. Building rows
 * still visits every output field.
 *
 * For example, to transform `(a, b, c)` into `(a, newB, c, newD)`, `outputOrdinals` is
 * `Seq(0, -1, 2, -1)` and `updatedValues` is `Seq(newB, newD)`. The first and third output fields
 * copy source fields 0 and 2. The negative entries use `newB` and `newD`, in that order.
 *
 * If a nullable `structExpr` evaluates to null, the result is null and `updatedValues` are not
 * evaluated. FILE cast rewrites also use this expression to preserve the source's nullability.
 */
private case class UpdateFieldsExpression(
    structExpr: Expression,
    updatedValues: Seq[Expression],
    outputOrdinals: Seq[Int],
    outputFields: Seq[StructField]) extends ConditionalExpression {

  override def children: Seq[Expression] = structExpr +: updatedValues

  override def nullable: Boolean = structExpr.nullable

  private lazy val indexedOrdinals = outputOrdinals.toArray
  private lazy val indexedUpdatedValues = updatedValues.toArray
  private lazy val needsSource = nullable || indexedOrdinals.exists(_ >= 0)

  override def alwaysEvaluatedInputs: Seq[Expression] =
    (if (needsSource) Seq(structExpr) else Nil) ++ (if (nullable) Nil else updatedValues)

  override def branchGroups: Seq[Seq[Expression]] = Nil

  override def withNewAlwaysEvaluatedInputs(
      inputs: Seq[Expression]): ConditionalExpression =
    copy(
      structExpr = if (needsSource) inputs.head else structExpr,
      updatedValues = if (nullable) updatedValues else if (needsSource) inputs.tail else inputs)

  override lazy val dataType: StructType = {
    val sourceFields = structExpr.dataType.asInstanceOf[StructType]
    val updated = indexedUpdatedValues.iterator
    StructType(indexedOrdinals.iterator.zip(outputFields.iterator).map {
      case (sourceOrdinal, field) =>
      if (sourceOrdinal >= 0) {
        sourceFields(sourceOrdinal)
      } else {
        val updatedValue = updated.next()
        field.copy(
          dataType = updatedValue.dataType,
          nullable = updatedValue.nullable)
      }
    }.toArray)
  }

  /** Returns one output field without evaluating the other copied or updated fields. */
  def extractField(ordinal: Int): Expression = {
    val sourceOrdinal = indexedOrdinals(ordinal)
    if (sourceOrdinal >= 0) {
      GetStructField(structExpr, sourceOrdinal)
    } else {
      val updatedIndex = outputOrdinals.take(ordinal).count(_ < 0)
      val expr = indexedUpdatedValues(updatedIndex)
      if (structExpr.nullable) {
        If(IsNull(structExpr), Literal(null, expr.dataType), expr)
      } else {
        expr
      }
    }
  }

  override def eval(input: InternalRow): Any = {
    val sourceRow = if (needsSource) {
      structExpr.eval(input).asInstanceOf[InternalRow]
    } else {
      null
    }
    if (sourceRow == null && nullable) {
      null
    } else {
      val values = new Array[Any](indexedOrdinals.length)
      var updatedIndex = 0
      var i = 0
      while (i < indexedOrdinals.length) {
        val sourceOrdinal = indexedOrdinals(i)
        if (sourceOrdinal >= 0) {
          values(i) = if (sourceRow == null) {
            null
          } else {
            sourceRow.get(sourceOrdinal, dataType(i).dataType)
          }
        } else {
          values(i) = indexedUpdatedValues(updatedIndex).eval(input)
          updatedIndex += 1
        }
        i += 1
      }
      new GenericInternalRow(values)
    }
  }

  override protected def withNewChildrenInternal(
      newChildren: IndexedSeq[Expression]): UpdateFieldsExpression =
    copy(structExpr = newChildren.head, updatedValues = newChildren.tail)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val rowClass = classOf[GenericInternalRow].getName
    val values = ctx.freshName("values")
    val sourceCode = if (needsSource) Some(structExpr.genCode(ctx)) else None
    val sourceRow = ctx.freshName("sourceRow")

    val copyValuesCode = if (outputOrdinals.exists(_ >= 0)) {
      val copiedFields = outputOrdinals.zipWithIndex.filter(_._1 >= 0)
        .groupBy { case (_, ordinal) =>
          (dataType(ordinal).dataType, dataType(ordinal).nullable)
        }
      val copyCodes = copiedFields.toSeq.map { case ((fieldType, fieldNullable), fields) =>
        val index = ctx.freshName("i")
        val sourceOrdinal = ctx.freshName("sourceOrdinal")
        val (firstSource, firstOutput) = fields.head
        val contiguous = fields.zipWithIndex.forall { case ((source, output), offset) =>
          source == firstSource + offset && output == firstOutput + offset
        }
        val (loopEnd, loopStep, sourceIndex, outputIndex) = if (contiguous) {
          (fields.length, 1, s"$index + $firstSource", s"$index + $firstOutput")
        } else {
          val ordinals = ctx.addReferenceObj("copyOrdinals",
            fields.flatMap { case (source, output) => Seq(output, source) }.toArray, "int[]")
          (fields.length * 2, 2, s"$ordinals[$index + 1]", s"$ordinals[$index]")
        }
        val value = CodeGenerator.getValue(sourceRow, fieldType, sourceOrdinal)
        val copiedValue = if (fieldNullable) {
          s"$sourceRow.isNullAt($sourceOrdinal) ? null : $value"
        } else {
          value
        }
        s"""
           |for (int $index = 0; $index < $loopEnd; $index += $loopStep) {
           |  int $sourceOrdinal = $sourceIndex;
           |  $values[$outputIndex] = $copiedValue;
           |}
         """.stripMargin
      }
      ctx.splitExpressionsWithCurrentInputs(
        expressions = copyCodes,
        funcName = "copyFields",
        extraArguments = Seq("InternalRow" -> sourceRow, "Object[]" -> values))
    } else {
      ""
    }

    val updatedOutputOrdinals = indexedOrdinals.indices.filter(indexedOrdinals(_) < 0)
    assert(updatedOutputOrdinals.length == updatedValues.length)
    val updatedCodes = updatedValues.zip(updatedOutputOrdinals).map { case (expr, ordinal) =>
      val eval = expr.genCode(ctx)
      s"""
         |${eval.code}
         |if (${eval.isNull}) {
         |  $values[$ordinal] = null;
         |} else {
         |  $values[$ordinal] = ${eval.value};
         |}
       """.stripMargin
    }
    val updatedValuesCode = if (updatedCodes.nonEmpty) {
      ctx.splitExpressionsWithCurrentInputs(
        expressions = updatedCodes,
        funcName = "updateFields",
        extraArguments = "Object[]" -> values :: Nil)
    } else {
      ""
    }

    val outputCode = s"""
       |Object[] $values = new Object[${outputOrdinals.length}];
       |${copyValuesCode}
       |${updatedValuesCode}
       |${ev.value} = new $rowClass($values);
       |$values = null;
       """.stripMargin

    sourceCode match {
      case Some(source) if nullable =>
        ev.copy(code = code"""
          |${source.code}
          |boolean ${ev.isNull} = ${source.isNull};
          |InternalRow ${ev.value} = null;
          |if (!${ev.isNull}) {
          |  InternalRow $sourceRow = ${source.value};
          |  $outputCode
          |}
        """.stripMargin)
      case Some(source) =>
        ev.copy(code = code"""
          |${source.code}
          |InternalRow $sourceRow = ${source.value};
          |${CodeGenerator.javaType(dataType)} ${ev.value};
          |$outputCode
        """.stripMargin, isNull = FalseLiteral)
      case None =>
        ev.copy(code = code"""
          |${CodeGenerator.javaType(dataType)} ${ev.value};
          |$outputCode
        """.stripMargin, isNull = FalseLiteral)
    }
  }
}

/**
 * Updates fields in a struct.
 */
case class UpdateFields(structExpr: Expression, fieldOps: Seq[StructFieldsOperation])
  extends Unevaluable {

  final override val nodePatterns: Seq[TreePattern] = Seq(UPDATE_FIELDS)

  override def checkInputDataTypes(): TypeCheckResult = {
    val dataType = structExpr.dataType
    if (!dataType.isInstanceOf[StructType]) {
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(0),
          "requiredType" -> toSQLType(StructType),
          "inputSql" -> toSQLExpr(structExpr),
          "inputType" -> toSQLType(structExpr.dataType))
      )
    } else if (newFieldSources.isEmpty) {
      DataTypeMismatch(
        errorSubClass = "CANNOT_DROP_ALL_FIELDS",
        messageParameters = Map.empty
      )
    } else {
      TypeCheckResult.TypeCheckSuccess
    }
  }

  override def children: Seq[Expression] = structExpr +: fieldOps.collect {
    case e: Expression => e
  }

  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): Expression =
    super.legacyWithNewChildren(newChildren)

  override def dataType: StructType = StructType(newFields)

  override def nullable: Boolean = structExpr.nullable

  override def prettyName: String = "update_fields"

  private[sql] def sqlString(
      render: Expression => String,
      quoteField: String => String): String = {
    def updateSql(inputSql: String, operations: Seq[StructFieldsOperation]): String = {
      val operationsSql = operations.map {
        case nested: UpdateNestedField =>
          val fieldSql = if (structExpr.resolved) {
            s"$inputSql.${quoteField(nested.name)}"
          } else {
            s"$inputSql[${render(Literal(nested.name))}]"
          }
          s"WithField(${updateSql(fieldSql, nested.fieldOps)})"
        case operation => render(operation)
      }
      s"$prettyName(${(inputSql +: operationsSql).mkString(", ")})"
    }
    updateSql(render(structExpr), fieldOps)
  }

  override def sql: String = sqlString(_.sql, quoteIdentifier)

  private lazy val newFieldSources: Seq[(StructField, UpdateFields.FieldSource)] =
    UpdateFields.fieldSources(structExpr, fieldOps)

  private lazy val newFields: Seq[StructField] = newFieldSources.map(_._1)

  /** Returns the expression for one output field without constructing the complete struct. */
  def newExpr(ordinal: Int): Expression = newFieldSources(ordinal)._2 match {
    case UpdateFields.Original(sourceOrdinal) => getFieldExpr(sourceOrdinal)
    case UpdateFields.Updated(expr) => expr
  }

  private def getFieldExpr(ordinal: Int): Expression = structExpr match {
    case c: CreateNamedStruct => c.valExprs(ordinal)
    case _ => GetStructField(structExpr, ordinal)
  }

  lazy val evalExpr: Expression = {
    def buildExpression(structRef: Expression): Expression = {
      val fieldSources = UpdateFields.fieldSources(structRef, fieldOps)
      val updatedValues = ArrayBuffer.empty[Expression]
      val outputOrdinals = fieldSources.map {
        case (_, UpdateFields.Original(ordinal)) => ordinal
        case (_, UpdateFields.Updated(expr)) =>
          updatedValues += expr
          -1
      }
      if (!structRef.nullable && outputOrdinals.forall(_ < 0)) {
        CreateNamedStruct(newFields.zip(updatedValues).flatMap { case (field, value) =>
          Seq(Literal(field.name), value)
        })
      } else {
        UpdateFieldsExpression(structRef, updatedValues.toSeq, outputOrdinals, newFields)
      }
    }
    structExpr match {
      case namedStruct: CreateNamedStruct =>
        val values = namedStruct.valExprs.toArray
        CreateNamedStruct(newFieldSources.flatMap { case (field, source) =>
          val value = source match {
            case UpdateFields.Original(ordinal) => values(ordinal)
            case UpdateFields.Updated(expr) => expr
          }
          Seq(Literal(field.name), value)
        })
      case _ if fieldOps.exists(_.isInstanceOf[UpdateNestedField]) =>
        With(structExpr) { case Seq(structRef) => buildExpression(structRef) }
      case _ =>
        buildExpression(structExpr)
    }
  }
}

object UpdateFields {
  /** Extracts one field from the expression built for an update, if possible. */
  private[sql] def extractField(structExpr: Expression, ordinal: Int): Option[Expression] = {
    structExpr match {
      // A non-deterministic source must not be evaluated again for the null check.
      case update: UpdateFieldsExpression if update.structExpr.deterministic =>
        Some(update.extractField(ordinal))
      case withExpr: With =>
        extractField(withExpr.child, ordinal).map(child => withExpr.copy(child = child))
      case inPlace: KeepWithInPlace =>
        extractField(inPlace.child, ordinal).map(child => inPlace.copy(child = child))
      case _ => None
    }
  }

  /** Describes where an output field gets its value without creating an expression for a copy. */
  private sealed trait FieldSource

  /** Copies the field at `ordinal` from the input struct. */
  private case class Original(ordinal: Int) extends FieldSource

  /** Computes the field from a `withField` value or a nested update of the current field. */
  private case class Updated(expr: Expression) extends FieldSource

  /**
   * Applies the requested field operations while retaining whether each output field is copied or
   * computed. This provenance lets evaluation copy unchanged fields by ordinal and lets extraction
   * return one field without constructing the complete struct.
   */
  private def fieldSources(
      structExpr: Expression,
      fieldOps: Seq[StructFieldsOperation]): Seq[(StructField, FieldSource)] = {
    val structType = structExpr.dataType.asInstanceOf[StructType]
    def expression(source: FieldSource): Expression = source match {
      case Original(ordinal) => structExpr match {
        case namedStruct: CreateNamedStruct => namedStruct.valExprs(ordinal)
        case _ => GetStructField(structExpr, ordinal)
      }
      case Updated(expr) => expr
    }
    val fields: Seq[(StructField, FieldSource)] = structType.fields.zipWithIndex.map {
      case (field, ordinal) =>
      field -> Original(ordinal)
    }.toImmutableArraySeq
    def applyOperation(
        current: Seq[(StructField, FieldSource)],
        operation: StructFieldsOperation): Seq[(StructField, FieldSource)] = operation match {
      case op: WithField =>
        val updated = StructField(op.name, op.valExpr.dataType, op.valExpr.nullable) ->
          Updated(op.valExpr)
        val result = ArrayBuffer.empty[(StructField, FieldSource)]
        var hasMatch = false
        current.foreach { fieldSource =>
          if (op.resolver(fieldSource._1.name, op.name)) {
            hasMatch = true
            result += updated
          } else {
            result += fieldSource
          }
        }
        if (!hasMatch) result += updated
        result.toSeq
      case op: DropField =>
        current.filterNot { case (field, _) => op.resolver(field.name, op.name) }
      case op =>
        throw SparkException.internalError(
          s"Unsupported StructFieldsOperation: ${op.getClass.getName}")
    }
    fieldOps.foldLeft(fields) { (current, operation) =>
      operation match {
        case nested: UpdateNestedField =>
          val currentType = StructType(current.map(_._1))
          val field = ExtractValue(
            Literal.create(null, currentType), Literal(nested.name), nested.resolver)
            .asInstanceOf[GetStructField]
          val updated = CurrentOrigin.withOrigin(nested.origin) {
            expression(current(field.ordinal)._2) match {
              case UpdateFields(input, previousOps) =>
                UpdateFields(input, previousOps ++ nested.fieldOps)
              case input => UpdateFields(input, nested.fieldOps)
            }
          }
          if (updated.checkInputDataTypes().isFailure) {
            TypeCoercionValidation.failOnTypeCheckResult(updated)
          }
          current.updated(field.ordinal,
            StructField(nested.name, updated.dataType, updated.nullable) -> Updated(updated))
        case other => applyOperation(current, other)
      }
    }
  }

  private def nameParts(fieldName: String): Seq[String] = {
    require(fieldName != null, "fieldName cannot be null")

    if (fieldName.isEmpty) {
      fieldName :: Nil
    } else {
      CatalystSqlParser.parseMultipartIdentifier(fieldName)
    }
  }

  /**
   * Adds/replaces field of `StructType` into `col` expression by name.
   */
  def apply(col: Expression, fieldName: String, expr: Expression): UpdateFields = {
    updateFieldsHelper(col, nameParts(fieldName), name => WithField(name, expr))
  }

  /**
   * Drops fields of `StructType` in `col` expression by name.
   */
  def apply(col: Expression, fieldName: String): UpdateFields = {
    updateFieldsHelper(col, nameParts(fieldName), name => DropField(name))
  }

  private def updateFieldsHelper(
      structExpr: Expression,
      namePartsRemaining: Seq[String],
      valueFunc: String => StructFieldsOperation) : UpdateFields = {
    val fieldName = namePartsRemaining.head
    if (namePartsRemaining.length == 1) {
      UpdateFields(structExpr, valueFunc(fieldName) :: Nil)
    } else {
      def nestedOperation(parts: Seq[String]): StructFieldsOperation = {
        if (parts.length == 1) valueFunc(parts.head)
        else UpdateNestedField(parts.head, Seq(nestedOperation(parts.tail)))
      }
      UpdateFields(structExpr,
        Seq(UpdateNestedField(fieldName, Seq(nestedOperation(namePartsRemaining.tail)))))
    }
  }
}
