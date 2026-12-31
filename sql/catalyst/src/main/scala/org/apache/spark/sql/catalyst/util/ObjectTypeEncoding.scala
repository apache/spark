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

package org.apache.spark.sql.catalyst.util

import scala.collection.mutable
import scala.util.control.NonFatal

import org.json4s.{JArray, JObject, JString}
import org.json4s.jackson.JsonMethods.{compact, render}

import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types._

/**
 * Converts the OBJECT types of a schema to the form in which catalogs and files store them, and
 * back. Spark versions without the OBJECT type can read the stored form: they see a STRUCT.
 *
 * In the stored form, each OBJECT is a STRUCT with the same fields. The metadata of the top-level
 * column lists the paths of these STRUCTs under [[OBJECTS_METADATA_KEY]]. A path is an array of
 * segments that starts with the column name, followed by a field name for each STRUCT or OBJECT,
 * "element" for an ARRAY, and "key" or "value" for a MAP. For example, the column `c` of type
 * `OBJECT<a: INT, b: ARRAY<OBJECT<x: INT>>>` is stored as
 * `STRUCT<a: INT, b: ARRAY<STRUCT<x: INT>>>` with this metadata:
 * {{{
 *   "__OBJECTS": [{"path": ["c"]}, {"path": ["c", "b", "element"]}]
 * }}}
 * The segments are not joined to a string, because field names can contain dots. A path is not a
 * plain array in the list, because [[Metadata]] does not support an array of arrays. The column
 * name in a path is not compared with the name of the column: Spark versions without the OBJECT
 * type copy the metadata of a column to its aliases, for example in CREATE TABLE AS SELECT.
 *
 * The type strings of CHAR/VARCHAR columns, see [[CharVarcharUtils]], are converted as well. A
 * [[UserDefinedType]] is left as it is. So are the defaults of the column: the text can have a
 * call of the `object` function, which only a Spark version with the OBJECT type can evaluate.
 *
 * Neither direction depends on `spark.sql.objectType.enabled`.
 */
private[sql] object ObjectTypeEncoding {

  val OBJECTS_METADATA_KEY = "__OBJECTS"

  private val PATH_KEY = "path"
  private val ELEMENT = "element"
  private val KEY = "key"
  private val VALUE = "value"

  private val TYPE_STRING_KEY = CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY

  /**
   * Returns the stored form of `schema`. Do not call it for a schema that is already in this form:
   * it has no OBJECT, so the marker would be dropped. Fails if a STRUCT has two fields with the
   * same name and there is an OBJECT in one of them, because a path cannot tell them apart.
   */
  def encode(schema: StructType): StructType = StructType(schema.map(encodeColumn))

  private def encodeColumn(column: StructField): StructField = {
    val paths = objectPaths(column.dataType, Vector(column.name))
    val encoded = mapTypeStrings(column)(CharVarcharUtils.replaceObjectInRawType)
    // The paths come from the type alone, so a marker that is already there is not kept.
    if (paths.nonEmpty) {
      val marker = paths.map { path =>
        new MetadataBuilder().putStringArray(PATH_KEY, path.toArray).build()
      }
      encoded.copy(
        dataType = DataTypeUtils.objectsAsStructs(encoded.dataType),
        metadata = new MetadataBuilder().withMetadata(encoded.metadata)
          .putMetadataArray(OBJECTS_METADATA_KEY, marker.toArray).build())
    } else if (encoded.metadata.contains(OBJECTS_METADATA_KEY)) {
      encoded.copy(metadata = encoded.metadata.withKeyRemoved(OBJECTS_METADATA_KEY))
    } else {
      encoded
    }
  }

  /** The paths of the OBJECTs in `dataType`, each before those of the OBJECTs in it. */
  private def objectPaths(dataType: DataType, path: Vector[String]): Seq[Vector[String]] = {
    dataType match {
      case StructLike(fields) =>
        val names = fields.map(_.name)
        val repeatedNames = names.diff(names.distinct).toSet
        val nested = fields.toSeq.flatMap { f =>
          val fieldPaths = objectPaths(f.dataType, path :+ f.name)
          if (fieldPaths.nonEmpty && repeatedNames.contains(f.name)) {
            throw QueryCompilationErrors.columnAlreadyExistsError(f.name)
          }
          fieldPaths
        }
        if (dataType.isInstanceOf[SqlObjectType]) path +: nested else nested
      case ArrayType(elementType, _) => objectPaths(elementType, path :+ ELEMENT)
      case MapType(keyType, valueType, _) =>
        objectPaths(keyType, path :+ KEY) ++ objectPaths(valueType, path :+ VALUE)
      case _ => Nil
    }
  }

  /** Also true for a [[UserDefinedType]] that is stored as an OBJECT: type strings show it. */
  private def hasObject(dataType: DataType): Boolean = dataType.existsRecursively {
    case _: SqlObjectType => true
    case u: UserDefinedType[_] => hasObject(u.sqlType)
    case _ => false
  }

  /**
   * Applies `convert` to the CHAR/VARCHAR type strings of `field` and of all fields nested in it.
   *
   * A type string can be out of date: after ALTER TABLE changes a nested field, a V2 catalog
   * stores the new type with the old string. The type decides, except where it has STRING: this
   * can stand for a CHAR or VARCHAR that only the string declares, also next to a CHAR or VARCHAR
   * in the type. So a declaration in the string is kept if its field is still there as a STRING.
   * As for a STRUCT, this includes a field that was changed from CHAR or VARCHAR to STRING, and a
   * renamed field loses a declaration that only the string has.
   */
  private def mapTypeStrings(field: StructField)(
      convert: (DataType, String) => Option[String]): StructField = {
    def mapNested(dataType: DataType): DataType = dataType match {
      case StructType(fields) => StructType(fields.map(mapTypeStrings(_)(convert)))
      case SqlObjectType(fields) => SqlObjectType(fields.map(mapTypeStrings(_)(convert)))
      case a: ArrayType => a.copy(elementType = mapNested(a.elementType))
      case m: MapType =>
        m.copy(keyType = mapNested(m.keyType), valueType = mapNested(m.valueType))
      case other => other
    }
    val dataType = field.dataType
    val metadata = CharVarcharUtils.getRawTypeString(field.metadata) match {
      case Some(typeString) if hasObject(dataType) || typeString.contains("object<") =>
        val builder = new MetadataBuilder().withMetadata(field.metadata)
        val current = convert(dataType, typeString).orElse {
          val declared = withDeclaredTypes(dataType, typeString)
          if (CharVarcharUtils.hasCharVarchar(declared)) {
            convert(dataType, declared.catalogString)
          } else {
            None
          }
        }
        current match {
          case Some(s) => builder.putString(TYPE_STRING_KEY, s).build()
          case None => builder.remove(TYPE_STRING_KEY).build()
        }
      case _ => field.metadata
    }
    field.copy(dataType = mapNested(dataType), metadata = metadata)
  }

  /**
   * Returns `dataType` with the CHAR and VARCHAR types that `typeString` declares for its STRINGs.
   * The fields are matched by name, because the structure of `typeString` differs. If it cannot be
   * parsed, for example because it has a field name that needs quotes, its declarations are lost:
   * an error would make the table impossible to load.
   */
  private def withDeclaredTypes(dataType: DataType, typeString: String): DataType = {
    def restore(dt: DataType, declared: Option[DataType]): DataType = {
      def restoreFields(fields: Array[StructField]): Array[StructField] = {
        val declaredFields = declared.collect { case StructLike(fs) => fs }.getOrElse(Array.empty)
        fields.map { f =>
          val fieldType = declaredFields.filter(_.name == f.name) match {
            case Array(d) => Some(d.dataType)
            case _ => None
          }
          f.copy(dataType = restore(f.dataType, fieldType))
        }
      }
      dt match {
        case s: StringType if StringHelper.isPlainString(s) =>
          declared.collect {
            case c: CharType if c.toStringType == s => c
            case v: VarcharType if v.toStringType == s => v
          }.getOrElse(s)
        case StructType(fields) => StructType(restoreFields(fields))
        case SqlObjectType(fields) => SqlObjectType(restoreFields(fields))
        case a: ArrayType =>
          a.copy(elementType =
            restore(a.elementType, declared.collect { case d: ArrayType => d.elementType }))
        case m: MapType =>
          val declaredMap = declared.collect { case d: MapType => d }
          m.copy(
            keyType = restore(m.keyType, declaredMap.map(_.keyType)),
            valueType = restore(m.valueType, declaredMap.map(_.valueType)))
        case other => other
      }
    }
    val declared = try {
      Some(CharVarcharUtils.parseRawType(typeString))
    } catch {
      case NonFatal(_) => None
    }
    restore(dataType, declared)
  }

  /**
   * Returns the schema whose stored form is `schema`. The stored schema defines everything except
   * which STRUCTs are OBJECTs. A path that does not lead to a STRUCT is an error, as a STRUCT that
   * should be an OBJECT would be matched by position instead of by name. The error names the column
   * together with `tableName`.
   */
  def decode(schema: StructType, tableName: Seq[String] = Nil): StructType =
    StructType(schema.map(decodeColumn(_, tableName)))

  private def decodeColumn(column: StructField, tableName: Seq[String]): StructField = {
    val decoded = if (column.metadata.contains(OBJECTS_METADATA_KEY)) {
      column.copy(
        dataType = markObjects(column, tableName, readPaths(column, tableName)),
        metadata = column.metadata.withKeyRemoved(OBJECTS_METADATA_KEY))
    } else {
      column
    }
    mapTypeStrings(decoded)(CharVarcharUtils.restoreObjectInRawType)
  }

  /** Returns the paths of the marker, with the current name of the column as the first segment. */
  private def readPaths(column: StructField, tableName: Seq[String]): Seq[Vector[String]] = {
    val marker = column.metadata.jsonValue \ OBJECTS_METADATA_KEY
    def invalidMarker(): Nothing = throw QueryCompilationErrors.objectMetadataInvalidValueError(
      tableName :+ column.name, OBJECTS_METADATA_KEY, compact(render(marker)))
    marker match {
      case JArray(entries) if entries.nonEmpty => entries.map {
        case JObject(List((PATH_KEY, JArray(segments))))
            if segments.nonEmpty && segments.forall(_.isInstanceOf[JString]) =>
          column.name +: segments.tail.collect { case JString(segment) => segment }.toVector
        case _ => invalidMarker()
      }
      case _ => invalidMarker()
    }
  }

  /** Returns the type of `column` with an OBJECT instead of the STRUCT at each of the `paths`. */
  private def markObjects(
      column: StructField,
      tableName: Seq[String],
      paths: Seq[Vector[String]]): DataType = {
    val pathSet = paths.toSet
    val found = mutable.Set.empty[Vector[String]]

    def unresolvedPath(path: Vector[String]): Nothing =
      throw QueryCompilationErrors.objectMetadataUnresolvedPathError(
        tableName :+ column.name, OBJECTS_METADATA_KEY, path, column.dataType)

    def visit(dataType: DataType, path: Vector[String]): DataType = {
      val isObject = pathSet.contains(path)
      // The path is ambiguous if a STRUCT on it has a repeated field name.
      if (isObject && !found.add(path)) unresolvedPath(path)
      dataType match {
        case StructType(fields) =>
          val newFields = fields.map(f => f.copy(dataType = visit(f.dataType, path :+ f.name)))
          if (isObject) SqlObjectType(newFields) else StructType(newFields)
        case _ if isObject =>
          throw QueryCompilationErrors.objectMetadataPathNotStructError(
            tableName :+ column.name, OBJECTS_METADATA_KEY, path, dataType)
        case a: ArrayType => a.copy(elementType = visit(a.elementType, path :+ ELEMENT))
        case m: MapType =>
          m.copy(
            keyType = visit(m.keyType, path :+ KEY),
            valueType = visit(m.valueType, path :+ VALUE))
        case other => other
      }
    }

    val dataType = visit(column.dataType, Vector(column.name))
    paths.find(!found.contains(_)).foreach(unresolvedPath)
    dataType
  }
}
