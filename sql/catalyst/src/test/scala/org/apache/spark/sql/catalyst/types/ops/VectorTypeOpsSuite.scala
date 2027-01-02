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

package org.apache.spark.sql.catalyst.types.ops

import org.apache.spark.{SparkException, SparkFunSuite, SparkIllegalArgumentException, SparkUnsupportedOperationException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, InternalRow}
import org.apache.spark.sql.catalyst.encoders.RowEncoder
import org.apache.spark.sql.catalyst.expressions.{BindReferences, Expression, Literal, MutableProjection, SafeProjection, UnsafeProjection}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.types.{DataTypeUtils, PhysicalArrayType, PhysicalDataType}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, ArrayData, GenericArrayData}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class VectorTypeOpsSuite extends SparkFunSuite with SQLHelper {
  Seq(
    VectorDataType(FloatType, 2) -> Seq[Any](1.25f, -2.5f),
    VectorDataType(DoubleType, 3) -> Seq[Any](1.0000000001d, -2.5d, 0.0d)
  ).foreach { case (vector, coordinates) =>
    val array = ArrayType(vector.elementType, containsNull = false)

    test(s"${vector.sql} uses the ARRAY row layout but keeps its logical type") {
      withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
        assert(TypeApiOps(vector).get.dataType === vector)
        val ops = TypeOps(vector).get
        assert(ops.dataType === vector)
        assert(ops.getJavaClass === classOf[ArrayData])
        assert(PhysicalDataType(vector) === PhysicalArrayType(vector.elementType, false))
        assert(ops.rowRepresentationType === Some(array))
        assert(TypeOps(array).isEmpty && TypeApiOps(array).isEmpty)
      }
    }

    Seq("NO_CODEGEN", "CODEGEN_ONLY").foreach { mode =>
      test(s"$mode round-trips nullable and nested ${vector.sql} alongside an ordinary ARRAY") {
        withSQLConf(
            SQLConf.VECTOR_TYPE_ENABLED.key -> "true",
            SQLConf.CODEGEN_FACTORY_MODE.key -> mode) {
          val schema = new StructType()
            .add("required", vector, nullable = false)
            .add("optional", vector)
            .add("nested", new StructType().add("v", vector))
            .add("vectors", ArrayType(vector))
            .add("byId", MapType(IntegerType, vector))
            .add("ordinary", ArrayType(vector.elementType))
          val attributes = DataTypeUtils.toAttributes(schema)
          val bound = BindReferences.bindReferences[Expression](attributes, attributes)
          assert(bound.map(_.dataType) === schema.map(_.dataType))
          assert(bound.map(_.nullable) === schema.map(_.nullable))
          val unsafe = UnsafeProjection.create(bound)
          val safe = SafeProjection.create(bound)
          val mutable = MutableProjection.create(bound)

          def input(value: ArrayData, optional: ArrayData): InternalRow = InternalRow(
            value, optional, InternalRow(value), new GenericArrayData(Seq(value, null)),
            ArrayBasedMapData(Array(1, 2), Array(value, null)),
            new GenericArrayData(coordinates :+ null))

          def check(row: InternalRow): Unit = {
            def checkVector(value: ArrayData): Unit = {
              assert(value.numElements() === vector.dimension)
              assert(value.toSeq[Any](vector.elementType) === coordinates)
            }
            checkVector(row.get(0, vector).asInstanceOf[ArrayData])
            checkVector(row.getArray(1))
            checkVector(row.getStruct(2, 1).getArray(0))
            checkVector(row.getArray(3).getArray(0))
            assert(row.getArray(3).isNullAt(1))
            val values = row.getMap(4).valueArray()
            checkVector(values.getArray(0))
            assert(values.isNullAt(1))
            assert(row.getArray(5).toSeq[Any](vector.elementType) === (coordinates :+ null))
          }

          val value = new GenericArrayData(coordinates)
          val serialized = unsafe(input(value, value))
          check(serialized)
          val restored = safe(serialized)
          val copied = mutable(serialized)
          val next = unsafe(input(new GenericArrayData(coordinates.reverse), null))
          check(restored)
          check(copied)
          assert(next.isNullAt(1))
          assert(safe(next).isNullAt(1))
          assert(mutable(next).isNullAt(1))
        }
      }
    }
  }

  test("VECTOR registration preserves the feature gate and external value checks") {
    val vector = VectorDataType(FloatType, 2)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      val error = intercept[SparkException] {
        CatalystTypeConverters.createToCatalystConverter(ArrayType(vector))
      }
      assert(error.getCondition === "FEATURE_NOT_ENABLED")
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val convert = CatalystTypeConverters.createToCatalystConverter(vector)
      assert(convert(null) == null)
      val error = intercept[SparkIllegalArgumentException](convert(Array(1f, 2f)))
      assert(error.getCondition === "INVALID_EXTERNAL_VALUE")
      val toScala = CatalystTypeConverters.createToScalaConverter(vector)
      assert(toScala(null) == null)
      intercept[SparkUnsupportedOperationException](toScala(new GenericArrayData(Array(1f, 2f))))
      val encoderError = intercept[AnalysisException] {
        RowEncoder.encoderFor(new StructType().add("v", vector))
      }
      assert(encoderError.getCondition === "UNSUPPORTED_DATA_TYPE_FOR_ENCODER")
    }
  }

  test("typed literals cannot turn external arrays into VECTOR values") {
    val vector = VectorDataType(FloatType, 2)
    val external = Array(1f, 2f, 3f)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      val error = intercept[SparkException](Literal.create(external, vector))
      assert(error.getCondition === "FEATURE_NOT_ENABLED")
    }
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      Seq(vector -> external, ArrayType(vector) -> Seq(external)).foreach { case (dt, value) =>
        val error = intercept[SparkIllegalArgumentException](Literal.create(value, dt))
        assert(error.getCondition === "INVALID_EXTERNAL_VALUE")
      }
      assert(Literal.create(null, vector).value == null)
      assert(Literal.create(external, ArrayType(FloatType)).value.isInstanceOf[ArrayData])
    }
  }
}
