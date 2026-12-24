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

package org.apache.spark.sql.catalyst.expressions.codegen

import java.nio.charset.StandardCharsets

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.encoders.EncoderUtils
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.objects.{
  CatalystToExternalMap,
  MapObjects,
  UnresolvedCatalystToExternalMap}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.ArrayImplicits._

/**
 * A test suite for generated projections
 */
class GeneratedProjectionSuite extends SparkFunSuite with ExpressionEvalHelper {

  test("generated projections on wider table") {
    val N = 1000
    val wideRow1 = new GenericInternalRow((0 until N).toArray[Any])
    val schema1 = StructType((1 to N).map(i => StructField("", IntegerType)))
    val wideRow2 = new GenericInternalRow(
      (0 until N).map(i => UTF8String.fromString(i.toString)).toArray[Any])
    val schema2 = StructType((1 to N).map(i => StructField("", StringType)))
    val joined = new JoinedRow(wideRow1, wideRow2)
    val joinedSchema = StructType(schema1 ++ schema2)
    val nested = new JoinedRow(InternalRow(joined, joined), joined)
    val nestedSchema = StructType(
      Seq(StructField("", joinedSchema), StructField("", joinedSchema)) ++ joinedSchema)

    // test generated UnsafeProjection
    val unsafeProj = UnsafeProjection.create(nestedSchema)
    val unsafe: UnsafeRow = unsafeProj(nested)
    (0 until N).foreach { i =>
      val s = UTF8String.fromString(i.toString)
      assert(i === unsafe.getInt(i + 2))
      assert(s === unsafe.getUTF8String(i + 2 + N))
      assert(i === unsafe.getStruct(0, N * 2).getInt(i))
      assert(s === unsafe.getStruct(0, N * 2).getUTF8String(i + N))
      assert(i === unsafe.getStruct(1, N * 2).getInt(i))
      assert(s === unsafe.getStruct(1, N * 2).getUTF8String(i + N))
    }

    // test generated SafeProjection
    val safeProj = SafeProjection.create(nestedSchema)
    val result = safeProj(unsafe)
    // Can't compare GenericInternalRow with JoinedRow directly
    (0 until N).foreach { i =>
      val s = UTF8String.fromString(i.toString)
      assert(i === result.getInt(i + 2))
      assert(s === result.getUTF8String(i + 2 + N))
      assert(i === result.getStruct(0, N * 2).getInt(i))
      assert(s === result.getStruct(0, N * 2).getUTF8String(i + N))
      assert(i === result.getStruct(1, N * 2).getInt(i))
      assert(s === result.getStruct(1, N * 2).getUTF8String(i + N))
    }

    // test generated MutableProjection
    val exprs = nestedSchema.fields.zipWithIndex.map { case (f, i) =>
      BoundReference(i, f.dataType, true)
    }.toImmutableArraySeq
    val mutableProj = GenerateMutableProjection.generate(exprs)
    val row1 = mutableProj(result)
    assert(result === row1)
    val row2 = mutableProj(result)
    assert(result === row2)
  }

  test("SPARK-18016: generated projections on wider table requiring class-splitting") {
    val N = 4000
    val wideRow1 = new GenericInternalRow((0 until N).toArray[Any])
    val schema1 = StructType((1 to N).map(i => StructField("", IntegerType)))
    val wideRow2 = new GenericInternalRow(
      (0 until N).map(i => UTF8String.fromString(i.toString)).toArray[Any])
    val schema2 = StructType((1 to N).map(i => StructField("", StringType)))
    val joined = new JoinedRow(wideRow1, wideRow2)
    val joinedSchema = StructType(schema1 ++ schema2)
    val nested = new JoinedRow(InternalRow(joined, joined), joined)
    val nestedSchema = StructType(
      Seq(StructField("", joinedSchema), StructField("", joinedSchema)) ++ joinedSchema)

    // test generated UnsafeProjection
    val unsafeProj = UnsafeProjection.create(nestedSchema)
    val unsafe: UnsafeRow = unsafeProj(nested)
    (0 until N).foreach { i =>
      val s = UTF8String.fromString(i.toString)
      assert(i === unsafe.getInt(i + 2))
      assert(s === unsafe.getUTF8String(i + 2 + N))
      assert(i === unsafe.getStruct(0, N * 2).getInt(i))
      assert(s === unsafe.getStruct(0, N * 2).getUTF8String(i + N))
      assert(i === unsafe.getStruct(1, N * 2).getInt(i))
      assert(s === unsafe.getStruct(1, N * 2).getUTF8String(i + N))
    }

    // test generated SafeProjection
    val safeProj = SafeProjection.create(nestedSchema)
    val result = safeProj(unsafe)
    // Can't compare GenericInternalRow with JoinedRow directly
    (0 until N).foreach { i =>
      val s = UTF8String.fromString(i.toString)
      assert(i === result.getInt(i + 2))
      assert(s === result.getUTF8String(i + 2 + N))
      assert(i === result.getStruct(0, N * 2).getInt(i))
      assert(s === result.getStruct(0, N * 2).getUTF8String(i + N))
      assert(i === result.getStruct(1, N * 2).getInt(i))
      assert(s === result.getStruct(1, N * 2).getUTF8String(i + N))
    }

    // test generated MutableProjection
    val exprs = nestedSchema.fields.zipWithIndex.map { case (f, i) =>
      BoundReference(i, f.dataType, true)
    }.toImmutableArraySeq
    val mutableProj = GenerateMutableProjection.generate(exprs)
    val row1 = mutableProj(result)
    assert(result === row1)
    val row2 = mutableProj(result)
    assert(result === row2)
  }

  test("generated unsafe projection with array of binary") {
    val row = InternalRow(
      Array[Byte](1, 2),
      new GenericArrayData(Array(Array[Byte](1, 2), null, Array[Byte](3, 4))))
    val fields = (BinaryType :: ArrayType(BinaryType) :: Nil).toArray[DataType]

    val unsafeProj = UnsafeProjection.create(fields)
    val unsafeRow: UnsafeRow = unsafeProj(row)
    assert(java.util.Arrays.equals(unsafeRow.getBinary(0), Array[Byte](1, 2)))
    assert(java.util.Arrays.equals(unsafeRow.getArray(1).getBinary(0), Array[Byte](1, 2)))
    assert(unsafeRow.getArray(1).isNullAt(1))
    assert(unsafeRow.getArray(1).getBinary(1) === null)
    assert(java.util.Arrays.equals(unsafeRow.getArray(1).getBinary(2), Array[Byte](3, 4)))

    val safeProj = SafeProjection.create(fields)
    val row2 = safeProj(unsafeRow)
    assert(row2 === row)
  }

  test("padding bytes should be zeroed out") {
    val types = Seq(BooleanType, ByteType, ShortType, IntegerType, FloatType, BinaryType,
      StringType)
    val struct = StructType(types.map(StructField("", _, true)))
    val fields = Array[DataType](StringType, struct)
    val unsafeProj = UnsafeProjection.create(fields)

    val innerRow = InternalRow(false, 1.toByte, 2.toShort, 3, 4.0f,
      "".getBytes(StandardCharsets.UTF_8),
      UTF8String.fromString(""))
    val row1 = InternalRow(UTF8String.fromString(""), innerRow)
    val unsafe1 = unsafeProj(row1).copy()
    // create a Row with long String before the inner struct
    val row2 = InternalRow(UTF8String.fromString("a_long_string").repeat(10), innerRow)
    val unsafe2 = unsafeProj(row2).copy()
    assert(unsafe1.getStruct(1, 7) === unsafe2.getStruct(1, 7))
    val unsafe3 = unsafeProj(row1).copy()
    assert(unsafe1 === unsafe3)
    assert(unsafe1.getStruct(1, 7) === unsafe3.getStruct(1, 7))
  }

  test("SPARK-62153: OBJECT uses struct layout in projection code") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val emptyObjectType = SqlObjectType(Array.empty)
      val leafObjectType = SqlObjectType(Array(
        StructField("id", IntegerType, nullable = false),
        StructField("name", StringType, nullable = true),
        StructField("empty", emptyObjectType, nullable = false)))
      val objectArrayType = ArrayType(leafObjectType, containsNull = true)
      val objectMapType = MapType(leafObjectType, leafObjectType, valueContainsNull = true)
      val objectType = SqlObjectType(Array(
        StructField("required", leafObjectType, nullable = false),
        StructField("optional", leafObjectType, nullable = true),
        StructField("array", objectArrayType, nullable = false),
        StructField("map", objectMapType, nullable = false),
        StructField("struct", StructType(Seq(
          StructField("leaf", leafObjectType, nullable = true))), nullable = false)))

      def objectRow(base: Int, nullNested: Boolean = false): InternalRow = {
        val required = InternalRow(
          base,
          UTF8String.fromString(s"value-$base"),
          InternalRow.empty)
        val optionalValue = InternalRow(base + 1, null, InternalRow.empty)
        val optional: InternalRow = if (nullNested) null else optionalValue
        val array = new GenericArrayData(Array[Any](required, null, optionalValue))
        val map = new ArrayBasedMapData(
          new GenericArrayData(Array[Any](required, optionalValue)),
          new GenericArrayData(Array[Any](optionalValue, null)))
        InternalRow(required, optional, array, map, InternalRow(optional))
      }

      def assertLeaf(row: InternalRow, id: Int, name: String): Unit = {
        assert(row.getInt(0) == id)
        if (name == null) {
          assert(row.isNullAt(1))
        } else {
          assert(row.getUTF8String(1).toString == name)
        }
        assert(row.getStruct(2, 0).numFields == 0)
      }

      def assertObject(row: InternalRow, base: Int): Unit = {
        assertLeaf(row.getStruct(0, 3), base, s"value-$base")
        assertLeaf(row.getStruct(1, 3), base + 1, null)
        val array = row.getArray(2)
        assert(array.numElements() == 3)
        assertLeaf(array.getStruct(0, 3), base, s"value-$base")
        assert(array.isNullAt(1))
        assertLeaf(array.getStruct(2, 3), base + 1, null)
        val map = row.getMap(3)
        assertLeaf(map.keyArray().getStruct(0, 3), base, s"value-$base")
        assertLeaf(map.keyArray().getStruct(1, 3), base + 1, null)
        assertLeaf(map.valueArray().getStruct(0, 3), base + 1, null)
        assert(map.valueArray().isNullAt(1))
        assertLeaf(row.getStruct(4, 1).getStruct(0, 3), base + 1, null)
      }

      val recursiveTypes = Seq[DataType](
        objectType,
        ArrayType(objectType, containsNull = true),
        MapType(objectType, objectType, valueContainsNull = true),
        StructType(Seq(StructField("object", objectType, nullable = true))))
      recursiveTypes.foreach { dataType =>
        assert(GenerateUnsafeProjection.canSupport(dataType), dataType.toString)
      }

      assert(CodeGenerator.javaClass(objectType) == classOf[InternalRow])
      assert(EncoderUtils.dataTypeJavaClass(objectType) == classOf[InternalRow])
      assert(EncoderUtils.javaBoxedType(objectType) == classOf[InternalRow])
      val buffered = new CodegenContext().addBufferedState(objectType, "buffered", "input")
      assert(buffered.code.toString.contains("input.copy()"))

      val generated = GenerateUnsafeProjection.generate(Seq(
        BoundReference(0, objectType, nullable = false),
        BoundReference(1, objectType, nullable = true)))
      val withNull = generated(InternalRow(objectRow(1), null)).copy()
      assertObject(withNull.getStruct(0, 5), 1)
      assert(withNull.isNullAt(1))
      val withoutNull = generated(InternalRow(objectRow(3), objectRow(5))).copy()
      assertObject(withoutNull.getStruct(0, 5), 3)
      assertObject(withoutNull.getStruct(1, 5), 5)
      val withNestedNulls =
        generated(InternalRow(objectRow(7, nullNested = true), objectRow(9))).copy()
      assert(withNestedNulls.getStruct(0, 5).isNullAt(1))
      assert(withNestedNulls.getStruct(0, 5).getStruct(4, 1).isNullAt(0))

      val enabledResult = withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
        val enabledProjection = GenerateUnsafeProjection.generate(Seq(
          BoundReference(0, objectType, nullable = false),
          BoundReference(1, objectType, nullable = true)))
        enabledProjection(InternalRow(objectRow(3), objectRow(5))).copy()
      }
      assert(enabledResult === withoutNull)

      val interpreted = new InterpretedUnsafeProjection(Array(
        BoundReference(0, objectArrayType, nullable = false),
        BoundReference(1, objectMapType, nullable = false)))
      val interpretedInput = objectRow(7)
      val interpretedResult = interpreted(InternalRow(
        interpretedInput.getArray(2), interpretedInput.getMap(3)))
      assertLeaf(interpretedResult.getArray(0).getStruct(2, 3), 8, null)
      assertLeaf(interpretedResult.getMap(1).keyArray().getStruct(1, 3), 8, null)
      assertLeaf(interpretedResult.getMap(1).valueArray().getStruct(0, 3), 8, null)

      val sourceProjection = GenerateUnsafeProjection.generate(
        Seq(BoundReference(0, objectType, nullable = false)))
      val source = sourceProjection(InternalRow(objectRow(9))).getStruct(0, 5)
      val rowCopyProjection = GenerateUnsafeProjection.generate(
        Seq(BoundReference(0, objectType, nullable = false)))
      val rowCopy = rowCopyProjection(InternalRow(source))
      val safeCopyProjection = GenerateSafeProjection.generate(
        Seq(BoundReference(0, objectType, nullable = false)))
      val safeCopy = safeCopyProjection(InternalRow(source))
      val safeArrayCopyProjection = GenerateSafeProjection.generate(
        Seq(BoundReference(0, objectArrayType, nullable = false)))
      val safeArrayCopy = safeArrayCopyProjection(InternalRow(source.getArray(2)))
      val arrayCopyProjection = GenerateUnsafeProjection.generate(
        Seq(BoundReference(0, objectArrayType, nullable = false)))
      val arrayCopy = arrayCopyProjection(InternalRow(source.getArray(2)))
      sourceProjection(InternalRow(objectRow(11)))
      assertObject(rowCopy.getStruct(0, 5), 9)
      val safeObject = safeCopy.getStruct(0, 5)
      assert(safeObject.isInstanceOf[GenericInternalRow])
      assertObject(safeObject, 9)
      val safeArrayElem0 = safeArrayCopy.getArray(0).getStruct(0, 3)
      val safeArrayElem2 = safeArrayCopy.getArray(0).getStruct(2, 3)
      assert(safeArrayElem0.isInstanceOf[GenericInternalRow])
      assert(safeArrayElem2.isInstanceOf[GenericInternalRow])
      assertLeaf(safeArrayElem0, 9, "value-9")
      assertLeaf(safeArrayElem2, 10, null)
      assertLeaf(arrayCopy.getArray(0).getStruct(0, 3), 9, "value-9")
      assertLeaf(arrayCopy.getArray(0).getStruct(2, 3), 10, null)
    }
  }

  test("MutableProjection should not cache content from the input row") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val fields = Array(StructField("i", StringType))
      Seq[DataType](StructType(fields), SqlObjectType(fields)).foreach { dataType =>
        val mutableProj = GenerateMutableProjection.generate(
          Seq(BoundReference(0, dataType, true)))
        val row = new GenericInternalRow(1)
        mutableProj.target(row)

        val unsafeProj = GenerateUnsafeProjection.generate(
          Seq(BoundReference(0, dataType, true)))
        val unsafeRow = unsafeProj.apply(InternalRow(InternalRow(UTF8String.fromString("a"))))

        mutableProj.apply(unsafeRow)
        assert(row.getStruct(0, 1).getString(0) == "a")

        // Even if the input row of the mutable projection has been changed, the target mutable row
        // should keep same.
        unsafeProj.apply(InternalRow(InternalRow(UTF8String.fromString("b"))))
        assert(row.getStruct(0, 1).getString(0).toString == "a")
      }
    }
  }

  test("SafeProjection should not cache content from the input row") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      val fields = Array(StructField("i", StringType))
      Seq[DataType](StructType(fields), SqlObjectType(fields)).foreach { dataType =>
        val safeProj = GenerateSafeProjection.generate(
          Seq(BoundReference(0, dataType, true)))

        val unsafeProj = GenerateUnsafeProjection.generate(
          Seq(BoundReference(0, dataType, true)))
        val unsafeRow = unsafeProj.apply(InternalRow(InternalRow(UTF8String.fromString("a"))))

        val row = safeProj.apply(unsafeRow)
        assert(row.getStruct(0, 1).getString(0) == "a")

        // Even if the input row of the mutable projection has been changed, the target mutable row
        // should keep same.
        unsafeProj.apply(InternalRow(InternalRow(UTF8String.fromString("b"))))
        assert(row.getStruct(0, 1).getString(0).toString == "a")
      }
    }
  }

  test("SPARK-57180: SafeProjection over statically non-nullable fields") {
    // Non-nullable fields take the dead-branch-free path in GenerateSafeProjection (no
    // setNullAt). Cover atomic, struct and array types and verify the projected values.
    val fields = Array[DataType](
      IntegerType,
      StringType,
      new StructType().add("i", IntegerType, nullable = false),
      ArrayType(IntegerType, containsNull = false))
    val refs = fields.zipWithIndex.map { case (dt, i) =>
      BoundReference(i, dt, nullable = false)
    }.toImmutableArraySeq

    val safeProj = GenerateSafeProjection.generate(refs)
    val unsafeProj = GenerateUnsafeProjection.generate(refs)
    val input = InternalRow(
      1,
      UTF8String.fromString("a"),
      InternalRow(2),
      new GenericArrayData(Array(3, 4)))
    val row = safeProj.apply(unsafeProj.apply(input))

    assert(row.getInt(0) == 1)
    assert(row.getUTF8String(1).toString == "a")
    assert(row.getStruct(2, 1).getInt(0) == 2)
    assert(row.getArray(3).toIntArray().sameElements(Array(3, 4)))
  }

  test("SPARK-22699: GenerateSafeProjection should not use global variables for struct") {
    val safeProj = GenerateSafeProjection.generate(
      Seq(BoundReference(0, new StructType().add("i", IntegerType), true)))
    // Only the references object and the mutableRow, no variable for the struct field. The
    // outer-instance reference `this$0` is left out: Janino always emits it, while javac
    // (used by `spark.sql.codegen.compiler=jdk`) drops it when it is unused.
    val globalVariables = safeProj.getClass.getDeclaredFields
      .filterNot(f => f.isSynthetic || f.getName.startsWith("this$"))
      .map(_.getName)
    assert(globalVariables.toSet == Set("references", "mutableRow"))
  }

  test("SPARK-18016: generated projections on wider table requiring state compaction") {
    val N = 6000
    val wideRow1 = new GenericInternalRow(new Array[Any](N))
    val schema1 = StructType((1 to N).map(i => StructField("", IntegerType)))
    val wideRow2 = new GenericInternalRow(
      Array.tabulate[Any](N)(i => UTF8String.fromString(i.toString)))
    val schema2 = StructType((1 to N).map(i => StructField("", StringType)))
    val joined = new JoinedRow(wideRow1, wideRow2)
    val joinedSchema = StructType(schema1 ++ schema2)
    val nested = new JoinedRow(InternalRow(joined, joined), joined)
    val nestedSchema = StructType(
      Seq(StructField("", joinedSchema), StructField("", joinedSchema)) ++ joinedSchema)

    val safeProj = SafeProjection.create(nestedSchema)
    val result = safeProj(nested)

    // test generated MutableProjection
    val exprs = nestedSchema.fields.zipWithIndex.map { case (f, i) =>
      BoundReference(i, f.dataType, true)
    }.toImmutableArraySeq
    val mutableProj = GenerateMutableProjection.generate(exprs)
    val row1 = mutableProj(result)
    assert(result === row1)
    val row2 = mutableProj(result)
    assert(result === row2)
  }

  test("SPARK-33473: subexpression elimination for interpreted SafeProjection") {
    Seq("true", "false").foreach { enabled =>
      withSQLConf(
        SQLConf.SUBEXPRESSION_ELIMINATION_ENABLED.key -> enabled,
        SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.NO_CODEGEN.toString) {
        val one = BoundReference(0, DoubleType, true)
        val two = BoundReference(1, DoubleType, true)

        val mul = Multiply(one, two)
        val mul2 = Multiply(mul, mul)
        val sqrt = Sqrt(mul2)
        val sum = Add(mul2, sqrt)

        val proj = SafeProjection.create(Seq(sum))
        val result = (d1: Double, d2: Double) =>
          ((d1 * d2) * (d1 * d2)) + Math.sqrt((d1 * d2) * (d1 * d2))

        val inputRows = Seq(
          InternalRow.fromSeq(Seq(1.0, 2.0)),
          InternalRow.fromSeq(Seq(2.0, 3.0)),
          InternalRow.fromSeq(Seq(1.0, null)),
          InternalRow.fromSeq(Seq(null, 2.0)),
          InternalRow.fromSeq(Seq(3.0, 4.0)),
          InternalRow.fromSeq(Seq(null, null))
        )
        val expectedResults = Seq(
          result(1.0, 2.0),
          result(2.0, 3.0),
          null,
          null,
          result(3.0, 4.0),
          null
        )

        inputRows.zip(expectedResults).foreach { case (inputRow, expected) =>
          val projRow = proj.apply(inputRow)
          if (expected != null) {
            assert(projRow.getDouble(0) == expected)
          } else {
            assert(projRow.isNullAt(0))
          }
        }
      }
    }
  }

  test("SPARK-62153: getValueFromVector and object expressions handle SqlObjectType") {
    val objType = SqlObjectType(Array(StructField("i", IntegerType, nullable = false)))
    assert(CodeGenerator.getValueFromVector("vector", objType, "rowId") ===
      "vector.getStruct(rowId)")

    val arrayType = ArrayType(objType, containsNull = false)
    val mapObjects = MapObjects(
      e => e,
      BoundReference(0, arrayType, nullable = false),
      objType,
      elementNullable = false,
      customCollectionCls = Some(classOf[java.util.ArrayList[_]]))
    val unsafeArrayProj = GenerateUnsafeProjection.generate(
      Seq(BoundReference(0, arrayType, nullable = false)))
    val arrayProj = GenerateSafeProjection.generate(Seq(mapObjects))

    val firstArray = unsafeArrayProj(
      InternalRow(new GenericArrayData(Array[Any](InternalRow(1)))))
    val copiedList = arrayProj(firstArray).get(0, mapObjects.dataType)
      .asInstanceOf[java.util.List[InternalRow]]
    unsafeArrayProj(InternalRow(new GenericArrayData(Array[Any](InternalRow(2)))))
    assert(copiedList.get(0).getInt(0) === 1)

    val mapType = MapType(IntegerType, objType, valueContainsNull = false)
    val toMap = CatalystToExternalMap(UnresolvedCatalystToExternalMap(
      BoundReference(0, mapType, nullable = false),
      k => k,
      v => v,
      classOf[scala.collection.immutable.Map[_, _]]))
    val unsafeMapProj = GenerateUnsafeProjection.generate(
      Seq(BoundReference(0, mapType, nullable = false)))
    val mapProj = GenerateSafeProjection.generate(Seq(toMap))

    val firstMap = unsafeMapProj(InternalRow(new ArrayBasedMapData(
      new GenericArrayData(Array[Any](1)),
      new GenericArrayData(Array[Any](InternalRow(10))))))
    val copiedMap = mapProj(firstMap).get(0, toMap.dataType).asInstanceOf[Map[Int, InternalRow]]
    unsafeMapProj(InternalRow(new ArrayBasedMapData(
      new GenericArrayData(Array[Any](1)),
      new GenericArrayData(Array[Any](InternalRow(20))))))
    assert(copiedMap(1).getInt(0) === 10)
  }
}
