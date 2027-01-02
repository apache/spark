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

import org.json4s.{JArray, JString}
import org.json4s.jackson.JsonMethods.{compact, render}

import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types._

/**
 * Converts the OBJECT types of a schema to the form in which catalogs and files store them, and
 * back. Spark versions without the OBJECT type can read the stored form: they see a STRUCT.
 *
 * In the stored form, each OBJECT is a STRUCT with the same fields. The metadata of the innermost
 * column or nested field that contains the OBJECT has the path from there to the STRUCT, in a list
 * under [[OBJECTS_METADATA_KEY]]. The path is empty if the OBJECT is the type of the field itself.
 * Otherwise it has the segments "element" for an ARRAY, and "key" or "value" for a MAP, separated
 * by dots. For example, the column `c OBJECT<a: INT, b: ARRAY<OBJECT<x: INT>>>` is stored as
 * `c STRUCT<a: INT, b: ARRAY<STRUCT<x: INT>>>`, where `c` and `b` have this metadata:
 * {{{
 *   c: "__OBJECTS": [""]
 *   b: "__OBJECTS": ["element"]
 * }}}
 * A path has no field names, so it stays right when a Spark version without the OBJECT type changes
 * the schema: such a version keeps the metadata of a field that it renames, removes it with the
 * field, and adds fields without it. It also copies the metadata of a column or field to its
 * aliases, for example in CREATE TABLE AS SELECT.
 *
 * The type strings of CHAR/VARCHAR columns, see [[CharVarcharUtils]], are converted as well. A
 * [[UserDefinedType]] is left as it is. So are the defaults of the column: the text can have a
 * call of the `object` function, which only a Spark version with the OBJECT type can evaluate.
 *
 * Neither direction depends on `spark.sql.objectType.enabled`.
 */
private[sql] object ObjectTypeEncoding {

  val OBJECTS_METADATA_KEY = "__OBJECTS"

  private val ELEMENT = "element"
  private val KEY = "key"
  private val VALUE = "value"

  private val TYPE_STRING_KEY = CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY

  /**
   * Returns the stored form of `schema`. Do not call it for a schema that is already in this form:
   * it has no OBJECT, so the markers would be dropped.
   */
  def encode(schema: StructType): StructType = mapStruct(schema) { column =>
    markField(mapTypeStrings(column)(CharVarcharUtils.replaceObjectInRawType))
  }

  /**
   * Returns the stored `schema` without its markers, so that it has STRUCTs where it was encoded
   * from OBJECTs. This is for tables that cannot have an OBJECT: a Spark version without the type
   * copies the markers with the other metadata of a column, for example in CREATE TABLE AS SELECT.
   */
  def removeMarkers(schema: StructType): StructType = encode(schema)

  // Every load of a table converts its schema, and most schemas have no OBJECT. So the functions
  // below return a type or field that they don't change as it is, and copy only what they change.

  private def mapFields(fields: Array[StructField])(
      f: StructField => StructField): Array[StructField] = {
    val newFields = fields.map(f)
    if (newFields.corresponds(fields)(_ eq _)) fields else newFields
  }

  private def mapStruct(struct: StructType)(f: StructField => StructField): StructType = {
    val newFields = mapFields(struct.fields)(f)
    if (newFields eq struct.fields) struct else StructType(newFields)
  }

  private def withElementType(array: ArrayType, elementType: DataType): ArrayType =
    if (elementType eq array.elementType) array else array.copy(elementType = elementType)

  private def withKeyAndValueType(map: MapType, keyType: DataType, valueType: DataType): MapType =
    if ((keyType eq map.keyType) && (valueType eq map.valueType)) {
      map
    } else {
      map.copy(keyType = keyType, valueType = valueType)
    }

  private def withTypeAndMetadata(
      field: StructField, dataType: DataType, metadata: Metadata): StructField =
    if ((dataType eq field.dataType) && (metadata eq field.metadata)) {
      field
    } else {
      field.copy(dataType = dataType, metadata = metadata)
    }

  /** Replaces the OBJECTs in `field` with STRUCTs, and adds the markers for them. */
  private def markField(field: StructField): StructField = {
    val paths = mutable.ArrayBuffer.empty[String]

    def visit(dataType: DataType, path: String): DataType = dataType match {
      case s: StructType => mapStruct(s)(markField)
      case SqlObjectType(fields) =>
        paths += path
        StructType(fields.map(markField))
      case a: ArrayType => withElementType(a, visit(a.elementType, append(path, ELEMENT)))
      case m: MapType =>
        withKeyAndValueType(
          m, visit(m.keyType, append(path, KEY)), visit(m.valueType, append(path, VALUE)))
      case other => other
    }

    val dataType = visit(field.dataType, "")
    // The paths come from the type alone, so a marker that is already there is not kept.
    val metadata = if (paths.nonEmpty) {
      new MetadataBuilder().withMetadata(field.metadata)
        .putStringArray(OBJECTS_METADATA_KEY, paths.toArray).build()
    } else if (field.metadata.contains(OBJECTS_METADATA_KEY)) {
      field.metadata.withKeyRemoved(OBJECTS_METADATA_KEY)
    } else {
      field.metadata
    }
    withTypeAndMetadata(field, dataType, metadata)
  }

  private def append(path: String, segment: String): String =
    if (path.isEmpty) segment else s"$path.$segment"

  /** Also true for a [[UserDefinedType]] that is stored as an OBJECT: type strings show it. */
  private def hasObject(dataType: DataType): Boolean = dataType.existsRecursively {
    case _: SqlObjectType => true
    case u: UserDefinedType[_] => hasObject(u.sqlType)
    case _ => false
  }

  /**
   * Applies `convert` to the CHAR/VARCHAR type strings of `field` and of the fields nested in it,
   * except fields inside a [[UserDefinedType]]. Only the string of a field whose type has an
   * OBJECT, also in the storage type of a [[UserDefinedType]], or whose string has "object<" is
   * converted and corrected as described below. Every other type string, even an out-of-date one,
   * is left as it is.
   *
   * A type string can be out of date: after ALTER TABLE changes a nested field, a V2 catalog
   * stores the new type with the old string. The type decides, except where it has STRING: this
   * can stand for a CHAR or VARCHAR that only the string declares, also next to a CHAR or VARCHAR
   * in the type. So a declaration in the string is kept if its field is still there as a STRING.
   * As for a STRUCT, this includes a field that was changed from CHAR or VARCHAR to STRING, and a
   * renamed field loses a declaration that only the string has.
   *
   * An outdated string that cannot be parsed is not changed. As for a STRUCT, the schema can be
   * loaded, but [[CharVarcharUtils.getRawType]] fails, so the declarations are not lost silently.
   */
  private def mapTypeStrings(field: StructField)(
      convert: (DataType, String) => Option[String]): StructField = {
    def mapNested(dataType: DataType): DataType = dataType match {
      case s: StructType => mapStruct(s)(mapTypeStrings(_)(convert))
      case SqlObjectType(fields) => SqlObjectType(fields.map(mapTypeStrings(_)(convert)))
      case a: ArrayType => withElementType(a, mapNested(a.elementType))
      case m: MapType => withKeyAndValueType(m, mapNested(m.keyType), mapNested(m.valueType))
      case other => other
    }
    val dataType = field.dataType
    val metadata = CharVarcharUtils.getRawTypeString(field.metadata) match {
      case Some(typeString) if hasObject(dataType) || typeString.contains("object<") =>
        val builder = new MetadataBuilder().withMetadata(field.metadata)
        val current = convert(dataType, typeString).orElse {
          withDeclaredTypes(dataType, typeString) match {
            case Some(declared) if CharVarcharUtils.hasCharVarchar(declared) =>
              convert(dataType, declared.catalogString)
            case Some(_) => None
            case None => Some(typeString)
          }
        }
        current match {
          case Some(s) => builder.putString(TYPE_STRING_KEY, s).build()
          case None => builder.remove(TYPE_STRING_KEY).build()
        }
      case _ => field.metadata
    }
    withTypeAndMetadata(field, mapNested(dataType), metadata)
  }

  /**
   * Returns `dataType` with the CHAR and VARCHAR types that `typeString` declares for its STRINGs.
   * The fields are matched by name, because the structure of `typeString` differs. Returns None if
   * it cannot be parsed, for example because it has a field name that needs quotes.
   */
  private def withDeclaredTypes(dataType: DataType, typeString: String): Option[DataType] = {
    def restore(dt: DataType, declared: Option[DataType]): DataType = {
      def restoreFields(fields: Array[StructField]): Array[StructField] = {
        val declaredFields = declared.collect { case StructLike(fs) => fs }.getOrElse(Array.empty)
        val byName = declaredFields.groupBy(_.name)
        fields.map { f =>
          val fieldType = byName.get(f.name) match {
            case Some(Array(d)) => Some(d.dataType)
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
    declared.map(d => restore(dataType, Some(d)))
  }

  /**
   * Returns the schema whose stored form is `schema`. The stored schema defines everything except
   * which STRUCTs are OBJECTs. A path that does not lead to a STRUCT is an error, as a STRUCT that
   * should be an OBJECT would be matched without checking the names. The error names the column
   * together with `tableName`.
   */
  def decode(schema: StructType, tableName: Seq[String] = Nil): StructType =
    mapStruct(schema) { column =>
      mapTypeStrings(restoreField(column, tableName.reverse.toList))(
        CharVarcharUtils.restoreObjectInRawType)
    }

  /**
   * Restores the OBJECTs in `field`, and removes the markers for them. `parents` has the names of
   * the nested fields, the column and the table that lead to `field`, innermost first, for error
   * messages.
   */
  private def restoreField(field: StructField, parents: List[String]): StructField = {
    val fieldName = field.name :: parents
    val paths = readPaths(field, fieldName)
    var found = Set.empty[String]

    def visit(dataType: DataType, path: String, name: List[String]): DataType = {
      val isObject = paths.contains(path)
      if (isObject) found += path
      dataType match {
        case s: StructType =>
          val newStruct = mapStruct(s)(restoreField(_, name))
          if (isObject) SqlObjectType(newStruct.fields) else newStruct
        case _ if isObject =>
          throw QueryCompilationErrors.objectMetadataPathNotStructError(
            name.reverse, OBJECTS_METADATA_KEY, path, dataType)
        case a: ArrayType =>
          withElementType(a, visit(a.elementType, append(path, ELEMENT), ELEMENT :: name))
        case m: MapType =>
          withKeyAndValueType(
            m,
            visit(m.keyType, append(path, KEY), KEY :: name),
            visit(m.valueType, append(path, VALUE), VALUE :: name))
        case other => other
      }
    }

    val dataType = visit(field.dataType, "", fieldName)
    paths.find(!found.contains(_)).foreach { path =>
      throw QueryCompilationErrors.objectMetadataUnresolvedPathError(
        fieldName.reverse, OBJECTS_METADATA_KEY, path, field.dataType)
    }
    val metadata =
      if (paths.isEmpty) field.metadata else field.metadata.withKeyRemoved(OBJECTS_METADATA_KEY)
    withTypeAndMetadata(field, dataType, metadata)
  }

  /** Whether a field in `dataType` has a marker in its metadata. */
  def hasMarkers(dataType: DataType): Boolean = dataType match {
    case StructLike(fields) =>
      fields.exists(f => f.metadata.contains(OBJECTS_METADATA_KEY) || hasMarkers(f.dataType))
    case a: ArrayType => hasMarkers(a.elementType)
    case m: MapType => hasMarkers(m.keyType) || hasMarkers(m.valueType)
    case _ => false
  }

  /**
   * Returns `dataType` with a STRUCT replaced by an OBJECT wherever `like` has an OBJECT, and
   * without markers there. Fields are matched by name, so `dataType` can have fewer of them, as
   * after column pruning. With `likeNullability`, the attributes of an OBJECT, at any depth, have
   * the nullability of `like`: two OBJECT types with another nullability are different types.
   */
  def restoreTypes(
      dataType: DataType,
      like: DataType,
      likeNullability: Boolean = false): DataType = {
    restore(dataType, like, likeNullability, inObject = false)
  }

  private def restore(
      dataType: DataType,
      like: DataType,
      likeNullability: Boolean,
      inObject: Boolean): DataType = {
    def nullability(own: Boolean, other: Boolean): Boolean =
      if (likeNullability && inObject) other else own
    (dataType, like) match {
      case (StructLike(fields), SqlObjectType(likeFields)) =>
        SqlObjectType(restoreFields(fields, likeFields, likeNullability, inObject = true))
      case (StructType(fields), StructType(likeFields)) =>
        StructType(restoreFields(fields, likeFields, likeNullability, inObject))
      case (a: ArrayType, l: ArrayType) =>
        ArrayType(
          restore(a.elementType, l.elementType, likeNullability, inObject),
          nullability(a.containsNull, l.containsNull))
      case (m: MapType, l: MapType) =>
        MapType(
          restore(m.keyType, l.keyType, likeNullability, inObject),
          restore(m.valueType, l.valueType, likeNullability, inObject),
          nullability(m.valueContainsNull, l.valueContainsNull))
      case _ => dataType
    }
  }

  private def restoreFields(
      fields: Array[StructField],
      likeFields: Array[StructField],
      likeNullability: Boolean,
      inObject: Boolean): Array[StructField] = {
    val likeByName = likeFields.map(f => f.name -> f).toMap
    fields.map { f =>
      val metadata = if (f.metadata.contains(OBJECTS_METADATA_KEY)) {
        f.metadata.withKeyRemoved(OBJECTS_METADATA_KEY)
      } else {
        f.metadata
      }
      likeByName.get(f.name) match {
        case Some(like) =>
          f.copy(
            dataType = restore(f.dataType, like.dataType, likeNullability, inObject),
            nullable = if (likeNullability && inObject) like.nullable else f.nullable,
            metadata = metadata)
        case None => f.copy(metadata = metadata)
      }
    }
  }

  /**
   * Returns the paths of the marker of `field`, or an empty list if it has none. `name` has the
   * names that lead to `field`, innermost first.
   */
  private def readPaths(field: StructField, name: List[String]): Seq[String] = {
    if (field.metadata.contains(OBJECTS_METADATA_KEY)) {
      field.metadata.jsonValue \ OBJECTS_METADATA_KEY match {
        case JArray(paths) if paths.nonEmpty && paths.forall(_.isInstanceOf[JString]) =>
          paths.collect { case JString(path) => path }
        case marker =>
          throw QueryCompilationErrors.objectMetadataInvalidValueError(
            name.reverse, OBJECTS_METADATA_KEY, compact(render(marker)))
      }
    } else {
      Nil
    }
  }
}
