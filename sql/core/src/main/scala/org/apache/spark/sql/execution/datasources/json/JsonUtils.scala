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

package org.apache.spark.sql.execution.datasources.json

import org.apache.spark.SparkException
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, TypeCheckSuccess}
import org.apache.spark.sql.catalyst.expressions.ExprUtils
import org.apache.spark.sql.catalyst.json.JSONOptions
import org.apache.spark.sql.catalyst.util.TypeUtils
import org.apache.spark.sql.classic.Dataset
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.types._

object JsonUtils {
  // Both file APIs must agree on the physical schema, including SQL storage inside a UDT.
  private[sql] def supportsDataType(dt: DataType): Boolean = dt match {
    case _: GeometryType | _: GeographyType => false
    case _: AtomicType | NullType => true
    case StructLike(fields) => fields.forall(f => supportsDataType(f.dataType))
    case ArrayType(elementType, _) => supportsDataType(elementType)
    case mt @ MapType(keyType, valueType, _) =>
      // JSON object names are strings. Do not let a UUID schema bind a string key as bytes,
      // or declare an integer key that the reader cannot recover for a UUID-valued map.
      (keyType.isInstanceOf[StringType] || !TypeUtils.containsUuid(mt)) &&
        supportsDataType(keyType) && supportsDataType(valueType)
    case udt: UserDefinedType[_] => supportsDataType(udt.sqlType)
    case _ => false
  }

  /**
   * Sample JSON dataset as configured by `samplingRatio`.
   */
  def sample(json: Dataset[String], options: JSONOptions): Dataset[String] = {
    require(options.samplingRatio > 0,
      s"samplingRatio (${options.samplingRatio}) should be greater than 0")
    if (options.samplingRatio > 0.99) {
      json
    } else {
      json.sample(withReplacement = false, options.samplingRatio, 1)
    }
  }

  /**
   * Sample a JSON record RDD as configured by `samplingRatio`. Generic over the record type so the
   * multiLine path (`RDD[PortableDataStream]`) and the archive inference path (`RDD[InputStream]`)
   * share one sampler.
   */
  def sample[T](json: RDD[T], options: JSONOptions): RDD[T] = {
    require(options.samplingRatio > 0,
      s"samplingRatio (${options.samplingRatio}) should be greater than 0")
    if (options.samplingRatio > 0.99) {
      json
    } else {
      json.sample(withReplacement = false, options.samplingRatio, 1)
    }
  }

  def checkJsonSchema(schema: DataType): Unit = {
    ExprUtils.checkJsonSchema(schema) match {
      case DataTypeMismatch("INVALID_JSON_MAP_KEY_TYPE", _) =>
        throw QueryCompilationErrors.invalidJsonSchema(schema)
      case TypeCheckSuccess =>
      case result =>
        throw SparkException.internalError(s"Unknown type check result: $result.")
    }
  }
}
