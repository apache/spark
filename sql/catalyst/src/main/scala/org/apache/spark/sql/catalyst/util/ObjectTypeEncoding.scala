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
 * plain array in the list, because [[Metadata]] does not support an array of arrays.
 *
 * The type strings of CHAR/VARCHAR columns, see [[CharVarcharUtils]], are converted as well. A
 * [[UserDefinedType]] is left as it is.
 *
 * Neither direction depends on `spark.sql.objectType.enabled`.
 */
private[sql] object ObjectTypeEncoding {

  val OBJECTS_METADATA_KEY = "__OBJECTS"

  private val PATH_KEY = "path"
  private val ELEMENT = "element"
  private val KEY = "key"
  private val VALUE = "value"

  /** Returns the stored form of `schema`. */
  def encode(schema: StructType): StructType = StructType(schema.map(encodeColumn))

  private def encodeColumn(column: StructField): StructField = {
    val paths = objectPaths(column.dataType, Vector(column.name))
    val encoded = encodeTypeStrings(column)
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
        val nested = fields.toSeq.flatMap(f => objectPaths(f.dataType, path :+ f.name))
        if (dataType.isInstanceOf[SqlObjectType]) path +: nested else nested
      case ArrayType(elementType, _) => objectPaths(elementType, path :+ ELEMENT)
      case MapType(keyType, valueType, _) =>
        objectPaths(keyType, path :+ KEY) ++ objectPaths(valueType, path :+ VALUE)
      case _ => Nil
    }
  }

  /** Replaces "object" in the type strings of CHAR/VARCHAR columns, also of nested fields. */
  private def encodeTypeStrings(field: StructField): StructField = {
    val metadata = CharVarcharUtils.replaceObjectInRawType(field.dataType, field.metadata)
    field.copy(dataType = mapFields(field.dataType)(encodeTypeStrings), metadata = metadata)
  }

  /** Applies `f` to the fields of the STRUCTs and OBJECTs of `dataType` that are not in another. */
  private def mapFields(dataType: DataType)(f: StructField => StructField): DataType = {
    dataType match {
      case StructType(fields) => StructType(fields.map(f))
      case SqlObjectType(fields) => SqlObjectType(fields.map(f))
      case a: ArrayType => a.copy(elementType = mapFields(a.elementType)(f))
      case m: MapType =>
        m.copy(keyType = mapFields(m.keyType)(f), valueType = mapFields(m.valueType)(f))
      case other => other
    }
  }

  /**
   * Returns the schema whose stored form is `schema`. The stored schema defines everything except
   * which STRUCTs are OBJECTs. A path that does not lead to a STRUCT is an error, as a STRUCT that
   * should be an OBJECT would be matched by position instead of by name.
   */
  def decode(schema: StructType): StructType = StructType(schema.map(decodeColumn))

  private def decodeColumn(column: StructField): StructField = {
    val decoded = if (column.metadata.contains(OBJECTS_METADATA_KEY)) {
      val paths = readPaths(column).map { path =>
        if (path.head != column.name) throw unresolvedPathError(column, path)
        ObjectPath(path, path.tail)
      }
      column.copy(
        dataType = markObjects(column, column.dataType, paths),
        metadata = column.metadata.withKeyRemoved(OBJECTS_METADATA_KEY))
    } else {
      column
    }
    decodeTypeStrings(decoded)
  }

  /** A path of the marker, and the part of it that is not resolved yet. */
  private case class ObjectPath(path: Seq[String], rest: Seq[String])

  private def readPaths(column: StructField): Seq[Seq[String]] = {
    column.metadata.jsonValue \ OBJECTS_METADATA_KEY match {
      case JArray(entries) if entries.nonEmpty => entries.map {
        case JObject(List((PATH_KEY, JArray(segments))))
            if segments.nonEmpty && segments.forall(_.isInstanceOf[JString]) =>
          segments.collect { case JString(segment) => segment }
        case other => throw invalidValueError(column, compact(render(other)))
      }
      case other => throw invalidValueError(column, compact(render(other)))
    }
  }

  private def markObjects(
      column: StructField,
      dataType: DataType,
      paths: Seq[ObjectPath]): DataType = {
    if (paths.isEmpty) return dataType
    val (ending, nested) = paths.partition(_.rest.isEmpty)

    // Marks the OBJECTs in the types that `children` gives for their segments.
    def markChildren(children: (String, DataType)*): Seq[DataType] = {
      // A repeated name is ambiguous. No catalog or file format accepts such a STRUCT.
      nested.find(p => children.count(_._1 == p.rest.head) != 1).foreach { p =>
        throw unresolvedPathError(column, p.path)
      }
      children.map { case (segment, child) =>
        val childPaths = nested.collect {
          case p if p.rest.head == segment => p.copy(rest = p.rest.tail)
        }
        markObjects(column, child, childPaths)
      }
    }

    dataType match {
      case StructType(fields) =>
        val types = markChildren(fields.toSeq.map(f => f.name -> f.dataType): _*)
        val newFields = fields.zip(types).map { case (f, t) => f.copy(dataType = t) }
        if (ending.nonEmpty) SqlObjectType(newFields) else StructType(newFields)
      case _ if ending.nonEmpty =>
        throw QueryCompilationErrors.objectMetadataPathNotStructError(
          column.name, OBJECTS_METADATA_KEY, ending.head.path, dataType)
      case a: ArrayType =>
        val Seq(elementType) = markChildren(ELEMENT -> a.elementType)
        a.copy(elementType = elementType)
      case m: MapType =>
        val Seq(keyType, valueType) = markChildren(KEY -> m.keyType, VALUE -> m.valueType)
        m.copy(keyType = keyType, valueType = valueType)
      case _ => throw unresolvedPathError(column, nested.head.path)
    }
  }

  private def decodeTypeStrings(field: StructField): StructField = {
    val metadata = CharVarcharUtils.restoreObjectInRawType(field.dataType, field.metadata)
    field.copy(dataType = mapFields(field.dataType)(decodeTypeStrings), metadata = metadata)
  }

  private def invalidValueError(column: StructField, value: String): Throwable =
    QueryCompilationErrors.objectMetadataInvalidValueError(
      column.name, OBJECTS_METADATA_KEY, value)

  private def unresolvedPathError(column: StructField, path: Seq[String]): Throwable =
    QueryCompilationErrors.objectMetadataUnresolvedPathError(
      column.name, OBJECTS_METADATA_KEY, path, column.dataType)
}
