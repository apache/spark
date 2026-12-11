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

package org.apache.spark.sql.pipelines.autocdc

import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}

private[autocdc] object AutoCdcSchemaUtils {

  /**
   * Returns `schema` without fields matching `columnNamesToExclude`, preserving field order.
   */
  def excludeColumns(
      schema: StructType,
      columnNamesToExclude: Iterable[String],
      resolver: Resolver): StructType =
    StructType(schema.fields.filterNot(field =>
      columnNamesToExclude.exists(resolver(_, field.name))))

  /**
   * Returns field-name paths after recursively flattening nested structs, preserving schema order.
   *
   * Fields of every other data type, including arrays and maps, remain a single path. Their
   * element, key, and value types are not traversed.
   */
  def flattenStructFieldPaths(schema: StructType): Seq[Seq[String]] =
    schema.fields.toSeq.flatMap { field =>
      field.dataType match {
        case nested: StructType =>
          flattenStructFieldPaths(nested).map(field.name +: _)
        case _ => Seq(Seq(field.name))
      }
    }

  /**
   * Resolves an ignore-null selection against the top-level fields of `schema`, then flattens
   * selected structs into leaf paths. Arrays and maps remain opaque leaves.
   *
   * @param schema Schema against which to resolve and canonicalize the selection.
   * @param ignoreNullSelection Top-level columns selected for ignore-null handling.
   * @param resolver Case-sensitivity resolver for column name matching.
   * @return Raw, unquoted leaf-name parts in schema order, with spelling taken exactly from
   *   `schema`.
   */
  def resolveIgnoreNullLeafPaths(
      schema: StructType,
      ignoreNullSelection: ColumnSelection,
      resolver: Resolver): Seq[Seq[String]] = {
    val ignoreNullColumns = ColumnSelection.applyToSchema(
      schemaName = "ignoreNullSelection",
      schema = schema,
      columnSelection = Some(ignoreNullSelection),
      resolver = resolver
    )
    flattenStructFieldPaths(ignoreNullColumns)
  }

  /**
   * Returns the [[flattenStructFieldPaths]] of `schema` that are absent from `otherSchema`,
   * preserving `schema` order. A path is present in `otherSchema` if one of its flattened paths
   * has the same length and matches each name part under `resolver`.
   */
  def fieldPathsMissingFrom(
      schema: StructType,
      otherSchema: StructType,
      resolver: Resolver): Seq[Seq[String]] = {
    val otherPaths = flattenStructFieldPaths(otherSchema)
    flattenStructFieldPaths(schema).filterNot { path =>
      otherPaths.exists { otherPath =>
        otherPath.length == path.length && path.zip(otherPath).forall(resolver.tupled)
      }
    }
  }

  /**
   * Returns the paths of the fields nested in `dataType` that `otherType` lacks, at any depth,
   * preserving `dataType` order. Each path ends at the outermost missing field. Paths descend
   * into array elements and map keys and values as `element`, `key`, and `value`. Fields match by
   * name under `resolver`, and fields whose types differ in kind are not compared.
   */
  def nestedFieldPathsMissingFrom(
      dataType: DataType,
      otherType: DataType,
      resolver: Resolver): Seq[Seq[String]] = (dataType, otherType) match {
    case (struct: StructType, otherStruct: StructType) =>
      struct.fields.toSeq.flatMap { field =>
        otherStruct.fields.find(otherField => resolver(otherField.name, field.name)) match {
          case Some(otherField) =>
            nestedFieldPathsMissingFrom(field.dataType, otherField.dataType, resolver)
              .map(field.name +: _)
          case None => Seq(Seq(field.name))
        }
      }
    case (array: ArrayType, otherArray: ArrayType) =>
      nestedFieldPathsMissingFrom(array.elementType, otherArray.elementType, resolver)
        .map("element" +: _)
    case (map: MapType, otherMap: MapType) =>
      nestedFieldPathsMissingFrom(map.keyType, otherMap.keyType, resolver).map("key" +: _) ++
        nestedFieldPathsMissingFrom(map.valueType, otherMap.valueType, resolver)
          .map("value" +: _)
    case _ => Seq.empty
  }
}
