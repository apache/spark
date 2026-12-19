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
package org.apache.spark.sql.catalyst.expressions.ml

import org.apache.spark.sql.catalyst.expressions.{Cast, ExpectsInputTypes, Expression, Literal, RuntimeReplaceable}
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.trees.UnaryLike
import org.apache.spark.sql.internal.types.AbstractArrayType
import org.apache.spark.sql.types._

/**
 * Converts a numeric array to the SQL struct of an MLlib dense vector. Null arrays produce null
 * vectors. Nullable array elements are validated; non-nullable elements need no validation scan.
 * The ML APIs wrap the result with VectorUDT using wrap_udt.
 */
case class ArrayToVector(child: Expression)
  extends RuntimeReplaceable with ExpectsInputTypes with UnaryLike[Expression] {

  override def dataType: DataType = VectorScaleShift.vectorSqlType

  override def nullable: Boolean = child.nullable

  override def prettyName: String = "array_to_vector"

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(AbstractArrayType(NumericType), ArrayType(NullType), NullType))

  override lazy val replacement: Expression = {
    val containsNull = child.dataType match {
      case ArrayType(_, nullable) => nullable
      case _ => true
    }
    StaticInvoke(classOf[MLExpressionUtils], dataType, "arrayToVector",
      Seq(Cast(child, ArrayType(DoubleType, containsNull)), Literal(containsNull)),
      returnNullable = false)
  }

  override protected def withNewChildInternal(newChild: Expression): ArrayToVector = {
    copy(child = newChild)
  }
}
