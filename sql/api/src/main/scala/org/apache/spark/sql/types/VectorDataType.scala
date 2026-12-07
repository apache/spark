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
import org.apache.spark.sql.errors.DataTypeErrors

/**
 * A fixed-dimension vector of non-null FLOAT or DOUBLE coordinates. The vector itself may be
 * null. Both the coordinate type and the dimension are part of the type.
 *
 * The SQL form is `VECTOR(dimension, elementType)`.
 *
 * @param elementType
 *   The type of each coordinate, either [[FloatType]] or [[DoubleType]].
 * @param dimension
 *   The number of coordinates, which must be positive.
 * @since 4.5.0
 */
@Unstable
case class VectorDataType(elementType: DataType, dimension: Int) extends DataType {
  if (elementType == null) {
    throw DataTypeErrors.missingVectorCoordinateTypeError()
  }
  // TODO(SPARK-58787): Enforce the upper bound once the maximum dimension is specified.
  if (dimension <= 0) {
    throw DataTypeErrors.invalidVectorDimensionError(dimension.toString)
  }
  if (!VectorDataType.isSupportedElementType(elementType)) {
    throw DataTypeErrors.unsupportedVectorCoordinateTypeError(elementType)
  }

  override def typeName: String = "vector"

  override def simpleString: String = s"vector($dimension,${elementType.simpleString})"

  override def sql: String = s"VECTOR($dimension, ${elementType.sql})"

  override def defaultSize: Int =
    math.min(dimension.toLong * elementType.defaultSize, Int.MaxValue.toLong).toInt

  override private[sql] def jsonValue =
    ("type" -> typeName) ~ ("elementType" -> elementType.jsonValue) ~ ("dimension" -> dimension)

  override private[spark] def asNullable: VectorDataType = this

  override private[spark] def existsRecursively(f: DataType => Boolean): Boolean =
    f(this) || elementType.existsRecursively(f)
}

/**
 * @since 4.5.0
 */
@Unstable
object VectorDataType {
  val SUPPORTED_ELEMENT_TYPES: Seq[DataType] = Seq(FloatType, DoubleType)

  def isSupportedElementType(elementType: DataType): Boolean =
    SUPPORTED_ELEMENT_TYPES.contains(elementType)
}
