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

package org.apache.spark.sql.util

import java.util.Locale

import scala.collection.immutable.Queue
import scala.collection.mutable

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, NamedExpression}
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits.MultipartIdentifierHelper
import org.apache.spark.sql.connector.expressions.{BucketTransform, FieldReference, NamedTransform, Transform}
import org.apache.spark.sql.errors.{QueryCompilationErrors, QueryExecutionErrors}
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.SchemaValidationMode.{ALLOW_NEW_TOP_LEVEL_FIELDS, PROHIBIT_CHANGES}
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.SparkSchemaUtils


/**
 * Utils for handling schemas.
 *
 * TODO: Merge this file with [[org.apache.spark.ml.util.SchemaUtils]].
 */
private[spark] object SchemaUtils {

  /**
   * Class to represent a nested column path.
   */
  private[spark] case class ColumnPath(parts: Queue[String] = Queue.empty) {
    override def toString: String = parts.mkString(".")

    def prepended(part: String): ColumnPath = ColumnPath(parts.prepended(part))
  }

  /**
   * For the given dataType `dt` find all column paths that satisfy the given predicate `f`.
   */
  def findColumnPaths(dt: DataType)(f: DataType => Boolean): Seq[ColumnPath] = {
    dt match {
      case _ if f(dt) =>
        Seq(ColumnPath())

      case ArrayType(elementType, _) =>
        findColumnPaths(elementType)(f).map(p => p.prepended("element"))

      case MapType(keyType, valueType, _) =>
        findColumnPaths(keyType)(f).map(p => p.prepended("key")) ++
          findColumnPaths(valueType)(f).map(p => p.prepended("value"))

      case StructLike(fields) =>
        fields.flatMap { case StructField(name, dataType, _, _) =>
          findColumnPaths(dataType)(f).map(p => p.prepended(name))
        }.toSeq

      case _ =>
        Nil
    }
  }

  /**
   * Checks if an input schema has duplicate column names. This throws an exception if the
   * duplication exists.
   *
   * @param schema schema to check
   * @param caseSensitiveAnalysis whether duplication checks should be case sensitive or not
   */
  def checkSchemaColumnNameDuplication(
      schema: DataType,
      caseSensitiveAnalysis: Boolean = false): Unit = {
    schema match {
      case ArrayType(elementType, _) =>
        checkSchemaColumnNameDuplication(elementType, caseSensitiveAnalysis)
      case MapType(keyType, valueType, _) =>
        checkSchemaColumnNameDuplication(keyType, caseSensitiveAnalysis)
        checkSchemaColumnNameDuplication(valueType, caseSensitiveAnalysis)
      case structType: StructType =>
        val fields = structType.fields
        checkColumnNameDuplication(fields.map(_.name).toImmutableArraySeq, caseSensitiveAnalysis)
        fields.foreach { field =>
          checkSchemaColumnNameDuplication(field.dataType, caseSensitiveAnalysis)
        }
      case objectType: SqlObjectType =>
        objectType.checkAttributeNames(caseSensitiveAnalysis)
        objectType.fields.foreach { field =>
          checkSchemaColumnNameDuplication(field.dataType, caseSensitiveAnalysis)
        }
      case _ =>
    }
  }

  /**
   * Checks if an input schema has duplicate column names. This throws an exception if the
   * duplication exists.
   *
   * @param schema schema to check
   * @param resolver resolver used to determine if two identifiers are equal
   */
  def checkSchemaColumnNameDuplication(schema: StructType, resolver: Resolver): Unit = {
    checkSchemaColumnNameDuplication(schema, isCaseSensitiveAnalysis(resolver))
  }

  // Returns true if a given resolver is case-sensitive
  private def isCaseSensitiveAnalysis(resolver: Resolver): Boolean = {
    if (resolver == caseSensitiveResolution) {
      true
    } else if (resolver == caseInsensitiveResolution) {
      false
    } else {
      throw QueryExecutionErrors.unreachableError(
        ": A resolver to check if two identifiers are equal must be " +
        "`caseSensitiveResolution` or `caseInsensitiveResolution` in o.a.s.sql.catalyst.")
    }
  }

  /**
   * Checks if input column names have duplicate identifiers. This throws an exception if
   * the duplication exists.
   *
   * @param columnNames column names to check
   * @param resolver resolver used to determine if two identifiers are equal
   */
  def checkColumnNameDuplication(columnNames: Seq[String], resolver: Resolver): Unit = {
    checkColumnNameDuplication(columnNames, isCaseSensitiveAnalysis(resolver))
  }

  /**
   * Checks if input column names have duplicate identifiers. This throws an exception if
   * the duplication exists.
   *
   * @param columnNames column names to check
   * @param caseSensitiveAnalysis whether duplication checks should be case sensitive or not
   */
  def checkColumnNameDuplication(columnNames: Seq[String], caseSensitiveAnalysis: Boolean): Unit = {
    // scalastyle:off caselocale
    val names = if (caseSensitiveAnalysis) columnNames else columnNames.map(_.toLowerCase)
    // scalastyle:on caselocale
    if (names.distinct.length != names.length) {
      val columnName = names.groupBy(identity).toSeq.sortBy(_._1).collectFirst {
        case (x, ys) if ys.length > 1 => x
      }.get
      throw QueryCompilationErrors.columnAlreadyExistsError(columnName)
    }
  }

  /**
   * Returns all column names in this schema as a flat list. For example, a schema like:
   *   | - a
   *   | | - 1
   *   | | - 2
   *   | - b
   *   | - c
   *   | | - nest
   *   |   | - 3
   *   will get flattened to: "a", "a.1", "a.2", "b", "c", "c.nest", "c.nest.3"
   */
  def explodeNestedFieldNames(schema: StructType): Seq[String] = {
    def explode(schema: StructType): Seq[Seq[String]] = {
      def recurseIntoComplexTypes(complexType: DataType): Seq[Seq[String]] = {
        complexType match {
          case s: StructType => explode(s)
          case a: ArrayType => recurseIntoComplexTypes(a.elementType)
          case m: MapType =>
            recurseIntoComplexTypes(m.keyType).map(Seq("key") ++ _) ++
              recurseIntoComplexTypes(m.valueType).map(Seq("value") ++ _)
          case _ => Nil
        }
      }

      schema.flatMap {
        case StructField(name, s: StructType, _, _) =>
          Seq(Seq(name)) ++ explode(s).map(nested => Seq(name) ++ nested)
        case StructField(name, a: ArrayType, _, _) =>
          Seq(Seq(name)) ++ recurseIntoComplexTypes(a).map(nested => Seq(name) ++ nested)
        case StructField(name, m: MapType, _, _) =>
          Seq(Seq(name)) ++ recurseIntoComplexTypes(m).map(nested => Seq(name) ++ nested)
        case f => Seq(f.name) :: Nil
      }
    }

    explode(schema).map(UnresolvedAttribute.apply(_).name)
  }

  /**
   * Checks if the partitioning transforms are being duplicated or not. Throws an exception if
   * duplication exists.
   *
   * @param transforms the schema to check for duplicates
   * @param checkType contextual information around the check, used in an exception message
   * @param isCaseSensitive Whether to be case sensitive when comparing column names
   */
  def checkTransformDuplication(
      transforms: Seq[Transform],
      checkType: String,
      isCaseSensitive: Boolean): Unit = {
    val extractedTransforms = transforms.map {
      case b: BucketTransform =>
        val colNames =
          b.columns.map(c => UnresolvedAttribute(c.fieldNames().toImmutableArraySeq).name)
        // We need to check that we're not duplicating columns within our bucketing transform
        checkColumnNameDuplication(colNames, isCaseSensitive)
        b.name -> colNames
      case NamedTransform(transformName, refs) =>
        val fieldNameParts =
          refs.collect { case FieldReference(parts) => UnresolvedAttribute(parts).name }
        // We could also check that we're not duplicating column names here as well if
        // fieldNameParts.length > 1, but we're specifically not, because certain transforms can
        // be defined where this is a legitimate use case.
        transformName -> fieldNameParts
    }
    val normalizedTransforms = if (isCaseSensitive) {
      extractedTransforms
    } else {
      extractedTransforms.map(t => t._1 -> t._2.map(_.toLowerCase(Locale.ROOT)))
    }

    if (normalizedTransforms.distinct.length != normalizedTransforms.length) {
      val duplicateColumns = normalizedTransforms.groupBy(identity).collect {
        case (x, ys) if ys.length > 1 => s"${x._2.mkString(".")}"
      }
      throw new AnalysisException(
        errorClass = "_LEGACY_ERROR_TEMP_3058",
        messageParameters = Map(
          "checkType" -> checkType,
          "duplicateColumns" -> duplicateColumns.mkString(", ")))
    }
  }

  /**
   * Returns the given column's ordinal within the given `schema`. The length of the returned
   * position will be as long as how nested the column is.
   *
   * @param column The column to search for in the given struct. If the length of `column` is
   *               greater than 1, we expect to enter a nested field.
   * @param schema The current struct we are looking at.
   * @param resolver The resolver to find the column.
   */
  def findColumnPosition(
      column: Seq[String],
      schema: StructType,
      resolver: Resolver): Seq[Int] = {
    def find(column: Seq[String], schema: StructType, stack: Seq[String]): Seq[Int] = {
      if (column.isEmpty) return Nil
      val thisCol = column.head
      lazy val columnPath = UnresolvedAttribute(stack :+ thisCol).name
      val pos = schema.indexWhere(f => resolver(f.name, thisCol))
      if (pos == -1) {
        throw new IndexOutOfBoundsException(columnPath)
      }
      val children = schema(pos).dataType match {
        case StructLike(fields) =>
          find(column.tail, StructType(fields), stack :+ thisCol)
        case ArrayType(StructLike(fields), _) =>
          find(column.tail, StructType(fields), stack :+ thisCol)
        case o =>
          if (column.length > 1) {
            throw new AnalysisException(
              errorClass = "_LEGACY_ERROR_TEMP_3062",
              messageParameters = Map(
                "columnPath" -> columnPath,
                "o" -> o.toString,
                "attr" -> UnresolvedAttribute(column).name))
          }
          Nil
      }
      Seq(pos) ++ children
    }

    try {
      find(column, schema, Nil)
    } catch {
      case i: IndexOutOfBoundsException =>
        throw new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3060",
          messageParameters = Map("i" -> i.getMessage, "schema" -> schema.treeString))
      case e: AnalysisException =>
        throw new AnalysisException(
          errorClass = "_LEGACY_ERROR_TEMP_3061",
          messageParameters = Map("e" -> e.getMessage, "schema" -> schema.treeString))
    }
  }

  /**
   * Gets the name of the column in the given position.
   */
  def getColumnName(position: Seq[Int], schema: StructType): Seq[String] = {
    val topLevel = schema(position.head)
    val field = position.tail.foldLeft(Seq(topLevel.name) -> topLevel) {
      case (nameAndField, pos) =>
        nameAndField._2.dataType match {
          case StructLike(fields) =>
            val nowField = fields(pos)
            (nameAndField._1 :+ nowField.name) -> nowField
          case ArrayType(StructLike(fields), _) =>
            val nowField = fields(pos)
            (nameAndField._1 :+ nowField.name) -> nowField
          case _ =>
            throw new AnalysisException(
              errorClass = "_LEGACY_ERROR_TEMP_3059",
              messageParameters = Map(
                "pos" -> pos.toString,
                "schema" -> schema.treeString))
      }
    }
    field._1
  }

  def restoreOriginalOutputNames(
      projectList: Seq[NamedExpression],
      originalNames: Seq[String]): Seq[NamedExpression] = {
    projectList.zip(originalNames).map {
      case (attr: Attribute, name) => attr.withName(name)
      case (alias: Alias, name) => alias.withName(name)
      case (other, _) => other
    }
  }

  /**
   * @param str The string to be escaped.
   * @return The escaped string.
   */
  def escapeMetaCharacters(str: String): String = SparkSchemaUtils.escapeMetaCharacters(str)

  /**
   * Checks if a given data type has a non utf8 binary (implicit) collation type.
   */
  def hasNonUTF8BinaryCollation(dt: DataType): Boolean = {
    dt.existsRecursively {
      case st: StringType => !st.isUTF8BinaryCollation
      case _ => false
    }
  }

  /** Checks if a given data type has indeterminate collation. */
  def hasIndeterminateCollation(dt: DataType): Boolean = {
    dt.existsRecursively {
      case IndeterminateStringType => true
      case _ => false
    }
  }

  /**
   * Throws an error if the given schema has indeterminate collation.
   */
  def checkIndeterminateCollationInSchema(schema: StructType): Unit = {
    val indeterminatePaths = findColumnPaths(schema) {
      case IndeterminateStringType => true
      case _ => false
    }

    if (indeterminatePaths.nonEmpty) {
      throw QueryCompilationErrors.indeterminateCollationInSchemaError(indeterminatePaths)
    }
  }

  def checkNoCollationsInMapKeys(schema: DataType): Unit = schema match {
    case m: MapType =>
      if (hasNonUTF8BinaryCollation(m.keyType)) {
        throw QueryCompilationErrors.collatedStringsInMapKeysNotSupportedError()
      }
      checkNoCollationsInMapKeys(m.valueType)
    case StructLike(fields) => fields.foreach(field => checkNoCollationsInMapKeys(field.dataType))
    case a: ArrayType => checkNoCollationsInMapKeys(a.elementType)
    case _ =>
  }

  /**
   * Replaces any collated string type with non collated StringType
   * recursively in the given data type.
   */
  def replaceCollatedStringWithString(dt: DataType): DataType = dt match {
    case ArrayType(et, nullable) =>
      ArrayType(replaceCollatedStringWithString(et), nullable)
    case MapType(kt, vt, nullable) =>
      MapType(replaceCollatedStringWithString(kt), replaceCollatedStringWithString(vt), nullable)
    case StructType(fields) =>
      StructType(fields.map { field =>
        field.copy(dataType = replaceCollatedStringWithString(field.dataType))
      })
    case SqlObjectType(fields) =>
      SqlObjectType(fields.map { field =>
        field.copy(dataType = replaceCollatedStringWithString(field.dataType))
      })
    case st: StringType => StringHelper.removeCollation(st)
    case _ => dt
  }

  /**
   * Validates schema compatibility by recursively checking ID, type and nullability changes.
   *
   * @param schema the schema to validate against
   * @param otherSchema the other schema to check for compatibility
   * @param resolver the resolver that controls whether the validation is case sensitive
   * @param mode the validation mode that controls what changes are allowed
   * @param checkFieldIds whether to validate top-level and nested field IDs
   * @return sequence of error messages describing incompatibilities, empty if fully compatible
   */
  def validateSchemaCompatibility(
      schema: StructType,
      otherSchema: StructType,
      resolver: Resolver,
      mode: SchemaValidationMode,
      checkFieldIds: Boolean): Seq[String] = {
    checkSchemaColumnNameDuplication(schema, resolver)
    checkSchemaColumnNameDuplication(otherSchema, resolver)
    val errors = mutable.ArrayBuffer[String]()
    validateTypeCompatibility(
      schema,
      otherSchema,
      nullable = false,
      otherNullable = false,
      colPath = Seq.empty,
      resolver,
      mode,
      checkFieldIds,
      errors)
    errors.toSeq
  }

  private def validateTypeCompatibility(
      dataType: DataType,
      otherDataType: DataType,
      nullable: Boolean,
      otherNullable: Boolean,
      colPath: Seq[String],
      resolver: Resolver,
      mode: SchemaValidationMode,
      checkFieldIds: Boolean,
      errors: mutable.ArrayBuffer[String]): Unit = {
    if (nullable && !otherNullable) {
      errors += s"${colPath.fullyQuoted} is no longer nullable"
    } else if (!nullable && otherNullable) {
      errors += s"${colPath.fullyQuoted} is nullable now"
    }

    (dataType, otherDataType) match {
      case (StructLike(fields), StructLike(otherFields))
          if dataType.getClass == otherDataType.getClass =>
        val otherCandidates = index(otherFields, resolver)

        // Iterates the fields rather than the index so that every field is reported even when two
        // of them fold to one key, and so that the errors come out in schema order.
        fields.foreach { field =>
          matchField(otherCandidates, field.name, resolver) match {
            case Seq(otherField) =>
              val nameParts = colPath :+ field.name
              if (checkFieldIds) {
                for (id <- field.id; otherId <- otherField.id if id != otherId) {
                  errors += s"${nameParts.fullyQuoted} field ID has changed from $id to $otherId"
                }
              }
              validateTypeCompatibility(
                field.dataType,
                otherField.dataType,
                field.nullable,
                otherField.nullable,
                nameParts,
                resolver,
                mode,
                checkFieldIds,
                errors)
            case Seq() =>
              errors += s"${formatField(colPath, field)} has been removed"
            case several =>
              errors += s"${(colPath :+ field.name).fullyQuoted} matches more than one field: " +
                several.map(_.name).mkString("[", ", ", "]")
          }
        }

        if (mode == PROHIBIT_CHANGES || (mode == ALLOW_NEW_TOP_LEVEL_FIELDS && colPath.nonEmpty)) {
          val candidates = index(fields, resolver)
          otherFields.foreach { otherField =>
            if (matchField(candidates, otherField.name, resolver).isEmpty) {
              errors += s"${formatField(colPath, otherField)} has been added"
            }
          }
        }

      case (ArrayType(elem, containsNull), ArrayType(otherElem, otherContainsNull)) =>
        validateTypeCompatibility(
          elem,
          otherElem,
          containsNull,
          otherContainsNull,
          colPath :+ "element",
          resolver,
          mode,
          checkFieldIds,
          errors)

      case (MapType(keyType, valueType, valueContainsNull),
            MapType(otherKeyType, otherValueType, otherValueContainsNull)) =>
        validateTypeCompatibility(
          keyType,
          otherKeyType,
          nullable = false,
          otherNullable = false,
          colPath :+ "key",
          resolver,
          mode,
          checkFieldIds,
          errors)
        validateTypeCompatibility(
          valueType,
          otherValueType,
          valueContainsNull,
          otherValueContainsNull,
          colPath :+ "value",
          resolver,
          mode,
          checkFieldIds,
          errors)

      case _ if dataType != otherDataType =>
        errors += s"${colPath.fullyQuoted} type has changed " +
          s"from ${dataType.sql} to ${otherDataType.sql}"

      case _ =>
        // OK
    }
  }

  private def formatField(colPath: Seq[String], field: StructField): String = {
    val nameParts = colPath :+ field.name
    val name = nameParts.fullyQuoted
    val dataType = field.dataType.sql
    if (field.nullable) s"$name $dataType" else s"$name $dataType NOT NULL"
  }

  /**
   * Folds a name to the key that collects the fields a name may refer to.
   *
   * This is the first half of the identity rule name resolution is built on: `AttributeSeq` looks
   * attributes up by this key and only then filters the candidates with the resolver. The fold
   * alone is therefore not an identity: it can collect several fields a schema is allowed to keep
   * apart, and the resolver alone can equate names the fold separates (`equalsIgnoreCase` equates
   * U+017F LONG S with `s`, which this fold does not).
   *
   * In particular this key is NOT single-valued within a schema. `checkColumnNameDuplication` folds
   * with the JVM default locale rather than with `Locale.ROOT`, so under a Turkish, Azeri or
   * Lithuanian default locale it admits two names that fold to one key here. Callers must narrow a
   * multi-candidate match with the resolver instead of assuming there is at most one.
   */
  def foldName(name: String, caseSensitiveAnalysis: Boolean): String = {
    if (caseSensitiveAnalysis) name else name.toLowerCase(Locale.ROOT)
  }

  private def index(
      fields: Array[StructField],
      resolver: Resolver): Map[String, Seq[StructField]] = {
    val caseSensitive = isCaseSensitiveAnalysis(resolver)
    fields.groupBy(field => foldName(field.name, caseSensitive))
      .map { case (folded, group) => folded -> group.toSeq }
  }

  /**
   * Returns the fields `name` can refer to, the way column resolution decides it: fold to collect
   * candidates, then narrow them with the resolver.
   *
   * Both halves are always applied. A fold collision is not ambiguous by itself, because the
   * resolver can still tell the candidates apart, and picking one by position instead would pair a
   * captured field with a field resolution would not have chosen. Equally, a lone candidate the
   * fold collects is not a match until the resolver agrees: the fold equates U+0130 CAPITAL I WITH
   * DOT with `i` plus a combining dot while `equalsIgnoreCase` does not, so accepting it here would
   * call a schema compatible when no query can read that name out of it.
   */
  private def matchField(
      candidatesByFoldedName: Map[String, Seq[StructField]],
      name: String,
      resolver: Resolver): Seq[StructField] = {
    val caseSensitive = isCaseSensitiveAnalysis(resolver)
    candidatesByFoldedName
      .getOrElse(foldName(name, caseSensitive), Nil)
      .filter(f => resolver(f.name, name))
  }

  /**
   * Recursively clears field IDs from a data type.
   */
  def clearFieldIds(dataType: DataType): DataType = dataType match {
    case StructType(fields) => StructType(fields.map(clearFieldIds))

    case SqlObjectType(fields) => SqlObjectType(fields.map(clearFieldIds))

    case a: ArrayType =>
      val newElementType = clearFieldIds(a.elementType)
      if (newElementType ne a.elementType) a.copy(elementType = newElementType) else a

    case m: MapType =>
      val newKeyType = clearFieldIds(m.keyType)
      val newValueType = clearFieldIds(m.valueType)
      if ((newKeyType ne m.keyType) || (newValueType ne m.valueType)) {
        m.copy(keyType = newKeyType, valueType = newValueType)
      } else {
        m
      }

    case other =>
      other
  }

  private def clearFieldIds(field: StructField): StructField = {
    val fieldWithoutId = field.clearId()
    val newDataType = clearFieldIds(field.dataType)
    if (newDataType ne field.dataType) {
      fieldWithoutId.copy(dataType = newDataType)
    } else {
      fieldWithoutId
    }
  }
}

private[spark] sealed trait SchemaValidationMode

private[spark] object SchemaValidationMode {
  case object PROHIBIT_CHANGES extends SchemaValidationMode
  case object ALLOW_NEW_FIELDS extends SchemaValidationMode
  case object ALLOW_NEW_TOP_LEVEL_FIELDS extends SchemaValidationMode
}
