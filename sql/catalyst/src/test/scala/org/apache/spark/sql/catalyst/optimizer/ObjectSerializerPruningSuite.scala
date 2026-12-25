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

package org.apache.spark.sql.catalyst.optimizer

import scala.collection.mutable.ArrayBuffer
import scala.reflect.runtime.universe.TypeTag

import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.objects.Invoke
import org.apache.spark.sql.catalyst.plans.PlanTest
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class ObjectSerializerPruningSuite extends PlanTest {

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Batch("Object serializer pruning", FixedPoint(100),
      ObjectSerializerPruning,
      RemoveNoopOperators) :: Nil
  }

  implicit private def productEncoder[T <: Product : TypeTag]: ExpressionEncoder[T] =
    ExpressionEncoder[T]()

  test("collect struct types") {
    val dataTypes = Seq(
      IntegerType,
      ArrayType(IntegerType),
      StructType.fromDDL("a int, b int"),
      ArrayType(StructType.fromDDL("a int, b int, c string")),
      StructType.fromDDL("a struct<a:int, b:int>, b int"),
      MapType(IntegerType, StructType.fromDDL("a int, b int, c string")),
      MapType(StructType.fromDDL("a struct<a:int, b:int>, b int"), IntegerType),
      MapType(StructType.fromDDL("a int, b int"), StructType.fromDDL("c long, d string"))
    )

    val expectedTypes = Seq(
      Seq.empty[StructType],
      Seq.empty[StructType],
      Seq(StructType.fromDDL("a int, b int")),
      Seq(StructType.fromDDL("a int, b int, c string")),
      Seq(StructType.fromDDL("a struct<a:int, b:int>, b int"),
        StructType.fromDDL("a int, b int")),
      Seq(StructType.fromDDL("a int, b int, c string")),
      Seq(StructType.fromDDL("a struct<a:int, b:int>, b int"),
        StructType.fromDDL("a int, b int")),
      Seq(StructType.fromDDL("a int, b int"), StructType.fromDDL("c long, d string"))
    )

    dataTypes.zipWithIndex.foreach { case (dt, idx) =>
      val structs = ObjectSerializerPruning.collectStructType(dt, ArrayBuffer.empty[StructType])
      assert(structs === expectedTypes(idx))
    }
  }

  test("SPARK-60979: Prune a serializer by the exact field names") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val rowEncoder = ExpressionEncoder(
        new StructType().add("s", StructType.fromDDL("a string, A string, b int")))
      val prunedType = StructType.fromDDL("A string")
      val pruned = ObjectSerializerPruning.pruneSerializer(
        rowEncoder.namedExpressions.head, prunedType)
      assert(pruned.dataType === prunedType)
    }
  }

  test("SPARK-63310: prune STRUCT fields next to OBJECT fields, which are kept whole") {
    val objType = SqlObjectType(Array(
      StructField("A", LongType, nullable = false),
      StructField("b", StructType.fromDDL("q int, r string"))))
    val mapType = MapType(StringType, objType)
    val z = StructType.fromDDL("q int, r string")
    val prunedZ = StructType.fromDDL("r string")
    Seq(
      new StructType().add("o", objType).add("z", z) ->
        new StructType().add("o", objType).add("z", prunedZ),
      new StructType().add("z", z).add("o", objType) ->
        new StructType().add("z", prunedZ).add("o", objType),
      new StructType().add("z1", z).add("o", objType).add("z2", z) ->
        new StructType().add("z1", prunedZ).add("o", objType).add("z2", prunedZ),
      new StructType().add("m", mapType).add("z", z) ->
        new StructType().add("m", mapType).add("z", prunedZ),
      new StructType().add("m", MapType(objType, StringType)).add("z", z) ->
        new StructType().add("m", MapType(objType, StringType)).add("z", prunedZ)
    ).foreach { case (s, prunedS) =>
      val serializer = ExpressionEncoder(new StructType().add("s", s)).serializer.head
      val pruned = ObjectSerializerPruning.pruneSerializer(serializer, prunedS)
      assert(DataTypeUtils.sameType(pruned.dataType, prunedS))
      val objects = pruned.collect { case c: CreateObjectValue => c }
      assert(objects.length == 1)
      assert(DataTypeUtils.sameType(objects.head.child.dataType, StructType(objType.fields)))
    }
  }

  test("SPARK-26619: Prune the unused serializers from SerializeFromObject") {
    val testRelation = LocalRelation($"_1".int, $"_2".int)
    val serializerObject = CatalystSerde.serialize[(Int, Int)](
      CatalystSerde.deserialize[(Int, Int)](testRelation))
    val query = serializerObject.select($"_1")
    val optimized = Optimize.execute(query.analyze)
    val expected = serializerObject.copy(serializer = Seq(serializerObject.serializer.head)).analyze
    comparePlans(optimized, expected)
  }

  test("Prune nested serializers") {
    withSQLConf(SQLConf.SERIALIZER_NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      val testRelation = LocalRelation(
        $"_1".struct(StructType.fromDDL("_1 int, _2 string")), $"_2".int)
      val serializerObject = CatalystSerde.serialize[((Int, String), Int)](
        CatalystSerde.deserialize[((Int, String), Int)](testRelation))
      val query = serializerObject.select($"_1._1")
      val optimized = Optimize.execute(query.analyze)

      val prunedSerializer = serializerObject.serializer.head.transformDown {
        case CreateNamedStruct(children) =>
          CreateNamedStruct(children.take(2))
      }.transformUp {
        // Aligns null literal in `If` expression to make it resolvable.
        case i @ If(_: IsNull, Literal(null, dt), ser)
          if !DataTypeUtils.sameType(dt, ser.dataType) =>
          i.copy(trueValue = Literal(null, ser.dataType))
      }.asInstanceOf[NamedExpression]

      // `name` in `GetStructField` affects `comparePlans`. Maybe we can ignore
      // `name` in `GetStructField.equals`?
      val expected = serializerObject.copy(serializer = Seq(prunedSerializer))
        .select($"_1._1").analyze.transformAllExpressions {
        case g: GetStructField => g.copy(name = None)
      }
      comparePlans(optimized, expected)
    }
  }

  test("SPARK-32652: Prune nested serializers: RowEncoder") {
    withSQLConf(SQLConf.SERIALIZER_NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      val testRelation = LocalRelation($"i".struct(StructType.fromDDL("a int, b string")), $"j".int)
      val rowEncoder = ExpressionEncoder(new StructType()
        .add("i", new StructType().add("a", "int").add("b", "string"))
        .add("j", "int"))
      val serializerObject = CatalystSerde.serialize(
        CatalystSerde.deserialize(testRelation)(rowEncoder))(rowEncoder)
      val query = serializerObject.select($"i.a")
      val optimized = Optimize.execute(query.analyze)

      val prunedSerializer = serializerObject.serializer.head.transformDown {
        case CreateNamedStruct(children) => CreateNamedStruct(children.take(2))
      }.transformUp {
        // Aligns null literal in `If` expression to make it resolvable.
        case i @ If(invoke: Invoke, Literal(null, dt), ser) if invoke.functionName == "isNullAt" &&
            !DataTypeUtils.sameType(dt, ser.dataType) =>
          i.copy(trueValue = Literal(null, ser.dataType))
      }.asInstanceOf[NamedExpression]

      // `name` in `GetStructField` affects `comparePlans`. Maybe we can ignore
      // `name` in `GetStructField.equals`?
      val expected = serializerObject.copy(serializer = Seq(prunedSerializer))
        .select($"i.a").analyze.transformAllExpressions {
        case g: GetStructField => g.copy(name = None)
      }
      comparePlans(optimized, expected)
    }
  }
}
