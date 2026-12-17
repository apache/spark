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

package org.apache.spark.sql.execution.datasources.v2

import java.util

import org.apache.spark.{SparkFunSuite, SparkNumberFormatException}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{And, Cast, EqualTo, EvalMode, Expression, LessThan, Literal, Or, Rand}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.connector.catalog.InMemoryTable
import org.apache.spark.sql.connector.expressions.filter.{PartitionPredicate, Predicate}
import org.apache.spark.sql.connector.read.{Scan, SupportsPushDownV2Filters}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.connector.PartitionPredicateField
import org.apache.spark.sql.types.{ArrayType, CharType, IntegerType, MapType, StringType, StructField, StructType, VarcharType}
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

@DataSourceV2Test
class PushDownUtilsSuite extends SparkFunSuite with SQLHelper {

  test("restoring CHAR and VARCHAR preserves the pruned reader schema") {
    val values = MapType(CharType(2, "UTF8_LCASE"), VarcharType(4, "UNICODE"))
    val retained = StructField("retained", values, nullable = false).withComment("source field")
    val full = StructType(Seq(StructField("dropped", IntegerType), retained))
    def schemaOf(struct: StructType): StructType =
      new StructType().add("a", ArrayType(struct, containsNull = false))

    val tableSchema = CharVarcharUtils.replaceCharVarcharWithStringInSchemaAlways(schemaOf(full))
    val table = new InMemoryTable("test", tableSchema, Array.empty, util.Collections.emptyMap())
    val scanKey = SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key
    for (inScan <- Seq(false, true); firstClass <- Seq(false, true)) {
      withSQLConf(scanKey -> inScan.toString,
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> firstClass.toString,
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false") {
        val relation = DataSourceV2Relation.create(table, None, None)
        val analyzed = if (inScan && firstClass) schemaOf(full) else tableSchema
        assert(relation.schema("a").dataType === analyzed("a").dataType)

        // The root metadata describes the full column, including the field the reader dropped.
        // The reader can also report different bounds, collations, metadata or nullability.
        val declared = if (firstClass) values else {
          MapType(StringType("UTF8_LCASE"), StringType("UNICODE"))
        }
        def pruned(map: MapType): StructType = StructType(Seq(
          retained.copy(dataType = map.copy(valueContainsNull = false)).withComment("reader")))
        val binary = MapType(StringType, StringType)
        val readMaps = Seq(
          binary -> binary,
          MapType(VarcharType(8, "UNICODE"), CharType(3, "UTF8_LCASE")) ->
            MapType(StringType("UNICODE"), StringType("UTF8_LCASE")))
        for ((readMap, strings) <- readMaps) {
          val field = tableSchema("a").copy(dataType = schemaOf(pruned(readMap))("a").dataType,
            nullable = false)
          // Changing the switch after analysis must not change who supplies the bounds.
          val output = withSQLConf(scanKey -> (!inScan).toString) {
            PushDownUtils.toOutputAttrs(StructType(Seq(field)), relation).head
          }
          // With the flag off the analyzed leaves are STRING, even when the reader reports CHAR.
          val expectedMap = if (inScan) declared else strings
          assert(output.dataType === schemaOf(pruned(expectedMap))("a").dataType)
          assert(!output.nullable)
          assert(output.exprId === relation.output.head.exprId)
        }
      }
    }
  }

  test("an ordinary STRING column keeps the reader's collation") {
    val schema = new StructType().add("c", CharType(3, "UTF8_LCASE")).add("s", StringType)
    val table = new InMemoryTable("test", schema, Array.empty, util.Collections.emptyMap())
    val reported = new StructType().add("s", StringType("UNICODE"))
    val relation = DataSourceV2Relation.create(table, None, None)
    val output = PushDownUtils.toOutputAttrs(reported, relation)
    assert(output.map(_.dataType) === Seq(StringType("UNICODE")))
  }

  test("a partial V2 residual retains all original filters without a second push") {
    val p = DataTypeUtils.toAttribute(StructField("p", IntegerType))
    val i = DataTypeUtils.toAttribute(StructField("i", IntegerType))
    val guard = EqualTo(p, Literal(7))
    val x = EqualTo(i, Literal(1))
    val y = EqualTo(i, Literal(2))
    val disjunction = Or(And(guard, x), And(guard, y))
    val remainder = Or(x, y)
    val positive = LessThan(Literal(0), i)
    val fields = Some(Seq(PartitionPredicateField(Seq("p"), Some(p))))

    def v2(expr: Expression): Predicate = DataSourceV2Strategy.translateFilterV2(expr).get

    def check(
        offered: Seq[Expression],
        pushed: Seq[Expression],
        returned: Seq[Expression],
        useOriginals: Boolean = false): Unit = withClue(s"pushed=$pushed, returned=$returned: ") {
      val filters = LessThan(Rand(Literal(42L)), Literal(0.5)) +: offered
      var pushes = 0
      // Model a legacy connector that can deduplicate a rebuilt residual with an original offer.
      val builder = new SupportsPushDownV2Filters {
        private var reported = Array.empty[Predicate]
        override def supportsIterativePushdown(): Boolean = true
        override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
          pushes += 1
          assert(pushes == 1)
          assert(predicates.toSeq == offered.map(v2))
          def predicate(e: Expression): Predicate =
            if (useOriginals) predicates(offered.indexOf(e)) else v2(e)
          reported = pushed.map(predicate).toArray
          returned.map(predicate).toArray
        }
        override def pushedPredicates(): Array[Predicate] = reported
        override def build(): Scan = throw new UnsupportedOperationException
      }
      for (partitionFields <- Seq(None, fields)) {
        pushes = 0
        val (reported, residuals) = PushDownUtils.pushFilters(builder, filters, partitionFields)
        assert(residuals == filters)
        assert(reported == Right(pushed.map(v2)))
        assert(pushes == 1)
      }
    }

    // A legacy connector factors out the guard and returns a rebuilt OR.
    check(Seq(disjunction, positive), Seq(guard, positive), Seq(remainder))
    // The rebuilt OR also matches a separate offer, whether or not the source deduplicates it.
    val offers = Seq(disjunction, remainder)
    check(offers, Seq(guard), Seq(remainder, remainder))
    check(offers, Seq(guard), Seq(remainder))
    // Even if all omitted offers are reported as pushed, a surplus residual is ambiguous.
    check(offers, Seq(disjunction), Seq(remainder, remainder))
    // The source may deduplicate the rebuilt residual with the rejected second offer.
    check(offers, Seq(disjunction), Seq(remainder))
    // With the offers reversed, deduplication can keep the original rejected predicate.
    check(Seq(remainder, disjunction), Seq(disjunction), Seq(remainder), useOriginals = true)
  }

  test("copied V2 residuals retain source order and are eligible for partition pruning") {
    val p = DataTypeUtils.toAttribute(StructField("p", IntegerType))
    val guard = EqualTo(p, Literal(7))
    val upper = LessThan(p, Literal(10))

    // This connector accepts partition predicates and returns copies of the rest in reverse order.
    def builder: SupportsPushDownV2Filters = new SupportsPushDownV2Filters {
      private var accepted = Array.empty[Predicate]
      override def supportsIterativePushdown(): Boolean = true
      override def pushPredicates(predicates: Array[Predicate]): Array[Predicate] = {
        val (partition, other) = predicates.partition(_.isInstanceOf[PartitionPredicate])
        accepted ++= partition
        other.reverse.map(p => new Predicate(p.name(), p.children()))
      }
      override def pushedPredicates(): Array[Predicate] = accepted
      override def build(): Scan = throw new UnsupportedOperationException
    }

    val (_, residuals) = PushDownUtils.pushFilters(builder, Seq(guard, upper), None)
    assert(residuals == Seq(upper, guard))

    val fields = Some(Seq(PartitionPredicateField(Seq("p"), Some(p))))
    val (pushed, remaining) = PushDownUtils.pushFilters(builder, Seq(guard), fields)
    assert(pushed.exists(ps => ps.size == 1 && ps.head.isInstanceOf[PartitionPredicate]))
    assert(remaining.isEmpty)
  }

  test("SPARK-59572: only a runtime partition predicate keeps a key it cannot evaluate") {
    val ref = DataTypeUtils.toAttribute(StructField("p", StringType, nullable = true))
    val fields = Seq(PartitionPredicateField(Seq("p"), Some(ref)))
    // An ANSI cast of a non-numeric string throws when evaluated.
    val filter = EqualTo(Cast(ref, IntegerType, None, EvalMode.ANSI), Literal(1))
    val failing = InternalRow(UTF8String.fromString("hr"))

    // A runtime filter only prunes, so a partition it cannot evaluate is kept.
    val runtime = PushDownUtils.createRuntimePartitionPredicates(Seq(filter), fields)
    assert(runtime.size === 1)
    assert(runtime.head.eval(failing) === true)

    // Everywhere else Spark drops the filter the connector accepts, so the failure must surface.
    val (pushed, _) = PushDownUtils.createPartitionPredicates(Seq(filter), fields)
    assert(pushed.size === 1)
    intercept[SparkNumberFormatException](pushed.head.eval(failing))
  }
}
