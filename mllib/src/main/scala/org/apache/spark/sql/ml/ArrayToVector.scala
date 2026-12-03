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
package org.apache.spark.sql.ml

import org.apache.spark.ml.linalg.VectorUDT
import org.apache.spark.sql.catalyst.expressions.{ArrayTransform, Cast, CreateNamedStruct, ExpectsInputTypes, Expression, LambdaFunction, Literal, NamedLambdaVariable, RuntimeReplaceable, WrapUDT}
import org.apache.spark.sql.catalyst.expressions.objects.AssertNotNull
import org.apache.spark.sql.catalyst.trees.UnaryLike
import org.apache.spark.sql.internal.types.AbstractArrayType
import org.apache.spark.sql.types._

/**
 * Converts a numeric array to an MLlib dense vector without constructing a JVM vector. Null arrays
 * and null elements are rejected, as in the previous Scala UDF implementation.
 */
case class ArrayToVector(child: Expression)
  extends RuntimeReplaceable with ExpectsInputTypes with UnaryLike[Expression] {

  override val dataType: VectorUDT = new VectorUDT

  override def nullable: Boolean = false

  override def prettyName: String = "array_to_vector"

  override def inputTypes: Seq[AbstractDataType] =
    Seq(TypeCollection(AbstractArrayType(NumericType), ArrayType(NullType), NullType))

  override lazy val replacement: Expression = {
    val input = AssertNotNull(child, Seq("array_to_vector input"))
    val values = child.dataType match {
      case ArrayType(_, false) => Cast(input, ArrayType(DoubleType, containsNull = false))
      case _ =>
        val array = Cast(input, ArrayType(DoubleType, containsNull = true))
        val element = NamedLambdaVariable("element", DoubleType, nullable = true)
        ArrayTransform(array, LambdaFunction(
          AssertNotNull(element, Seq("array_to_vector element")), Seq(element)))
    }
    WrapUDT(CreateNamedStruct(Seq(
      Literal("type"), Literal(1.toByte),
      Literal("size"), Literal.create(null, IntegerType),
      Literal("indices"), Literal.create(null, ArrayType(IntegerType, containsNull = false)),
      Literal("values"), values)), dataType)
  }

  override protected def withNewChildInternal(newChild: Expression): ArrayToVector = {
    copy(child = newChild)
  }
}
