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

package org.apache.spark.sql.types

import org.json4s.JsonDSL._

import org.apache.spark.annotation.Unstable
import org.apache.spark.sql.catalyst.util.StringConcat
import org.apache.spark.sql.errors.DataTypeErrors
import org.apache.spark.sql.internal.SqlApiConf
import org.apache.spark.util.SparkStringUtils

/**
 * The data type representing an ordered collection of named attributes.
 *
 * Attribute names must be non-empty and unique: building the type with an empty or repeated
 * attribute name throws an `AnalysisException` with the OBJECT_EMPTY_ATTRIBUTE_NAME or
 * OBJECT_DUPLICATE_ATTRIBUTE condition. Names that differ only in case are accepted here and are
 * checked under the session's case sensitivity where a type is introduced or a data source schema
 * is validated.
 *
 * @since 4.5.0
 */
@Unstable
case class SqlObjectType(fields: Array[StructField]) extends DataType {

  // Only rules that hold in every session are checked here: catalogs and files rebuild persisted
  // schemas through this constructor, possibly in a session with another case sensitivity.
  {
    val names = new java.util.HashSet[String]()
    fields.indices.foreach { i =>
      val name = fields(i).name
      if (name.isEmpty) {
        throw DataTypeErrors.objectEmptyAttributeNameError(i + 1, this)
      }
      if (!names.add(name)) {
        throw DataTypeErrors.objectDuplicateAttributeError(name, this)
      }
    }
  }

  /** A STRUCT with the same fields, which is the schema of a `Row` with a value of this type. */
  @transient private[sql] lazy val toStructType: StructType = StructType(fields)

  private lazy val nameToIndex: Map[String, Int] = fields.map(_.name).zipWithIndex.toMap

  /** Returns the index of the attribute with exactly the given name, if there is one. */
  private[sql] def getFieldIndex(name: String): Option[Int] = nameToIndex.get(name)

  /**
   * Checks that the attribute names are unique under the given case sensitivity. Call this where
   * a type is introduced or a data source schema is validated, as
   * SchemaUtils.checkSchemaColumnNameDuplication does, but not from the constructor or
   * DataType.fromJson, through which catalogs and files rebuild persisted schemas. Nested types
   * are not checked.
   */
  private[sql] def checkAttributeNames(caseSensitive: Boolean): Unit = {
    // The constructor already rejects exact duplicates.
    if (!caseSensitive) {
      // Same semantics as caseInsensitiveResolution, which uses equalsIgnoreCase.
      val names = new java.util.TreeSet[String](String.CASE_INSENSITIVE_ORDER)
      fields.foreach { field =>
        if (!names.add(field.name)) {
          throw DataTypeErrors.objectDuplicateAttributeError(field.name, this)
        }
      }
    }
  }

  override def equals(that: Any): Boolean = that match {
    case SqlObjectType(otherFields) =>
      java.util.Arrays
        .equals(fields.asInstanceOf[Array[AnyRef]], otherFields.asInstanceOf[Array[AnyRef]])
    case _ => false
  }

  private lazy val _hashCode: Int = java.util.Arrays.hashCode(fields.asInstanceOf[Array[AnyRef]])
  override def hashCode(): Int = _hashCode

  override def toString(): String = {
    s"${getClass.getSimpleName}${fields.map(_.toString).mkString("(", ",", ")")}"
  }

  override def typeName: String = "object"

  override private[sql] def jsonValue =
    ("type" -> typeName) ~
      ("fields" -> fields.toSeq.map(_.jsonValue))

  override def defaultSize: Int = fields.map(_.dataType.defaultSize).sum

  override def simpleString: String = {
    SparkStringUtils.truncatedString(
      fields.toSeq,
      "object<",
      ",",
      ">",
      SqlApiConf.get.maxToStringFields,
      Some((f: StructField) => s"${f.name}:${f.dataType.simpleString}"))
  }

  private[sql] override def simpleString(maxNumberFields: Int): String = {
    SparkStringUtils.truncatedString(
      fields.toSeq,
      "object<",
      ",",
      ">",
      maxNumberFields,
      Some((f: StructField) => s"${f.name}:${f.dataType.simpleString(maxNumberFields)}"))
  }

  override def catalogString: String = {
    val stringConcat = new StringConcat()
    val len = fields.length
    stringConcat.append("object<")
    var i = 0
    while (i < len) {
      stringConcat.append(s"${fields(i).name}:${fields(i).dataType.catalogString}")
      i += 1
      if (i < len) stringConcat.append(",")
    }
    stringConcat.append(">")
    stringConcat.toString
  }

  override def sql: String = s"OBJECT<${fields.map(_.sql).mkString(", ")}>"

  override private[spark] def asNullable: SqlObjectType = {
    val newFields = fields.map { case StructField(name, dataType, nullable, metadata) =>
      StructField(name, dataType.asNullable, nullable = true, metadata)
    }
    SqlObjectType(newFields)
  }

  /**
   * Returns this type, where each attribute and nested value is nullable if it is nullable here
   * or in `other`. The types must be the same except for nullability and field metadata. Like for
   * a STRUCT, the result has the metadata of the left side.
   *
   * This is not part of `StructType.merge`, because a lambda there changes the computed
   * `serialVersionUID` of the `StructType` companion object, which Spark Connect checks (see
   * `UdfSerialization`).
   */
  private[sql] def mergeNullability(other: SqlObjectType): SqlObjectType = {
    def mergeFields(left: Array[StructField], right: Array[StructField]): Array[StructField] =
      left.zip(right).map { case (l, r) =>
        l.copy(dataType = merge(l.dataType, r.dataType), nullable = l.nullable || r.nullable)
      }
    def merge(left: DataType, right: DataType): DataType = (left, right) match {
      case (ArrayType(l, lNull), ArrayType(r, rNull)) => ArrayType(merge(l, r), lNull || rNull)
      case (MapType(lKey, lValue, lNull), MapType(rKey, rValue, rNull)) =>
        MapType(merge(lKey, rKey), merge(lValue, rValue), lNull || rNull)
      case (StructType(l), StructType(r)) => StructType(mergeFields(l, r))
      case (SqlObjectType(l), SqlObjectType(r)) => SqlObjectType(mergeFields(l, r))
      case _ => left
    }
    SqlObjectType(mergeFields(fields, other.fields))
  }

  override private[spark] def existsRecursively(f: DataType => Boolean): Boolean = {
    f(this) || fields.exists(field => field.dataType.existsRecursively(f))
  }

  override private[spark] def transformRecursively(
      f: PartialFunction[DataType, DataType]): DataType = {
    if (f.isDefinedAt(this)) {
      return f(this)
    }
    SqlObjectType(fields.map { field =>
      field.copy(dataType = field.dataType.transformRecursively(f))
    })
  }
}
