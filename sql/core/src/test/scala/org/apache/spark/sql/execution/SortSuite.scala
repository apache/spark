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

package org.apache.spark.sql.execution

import java.util.UUID

import scala.util.Random

import org.apache.spark.AccumulatorSuite
import org.apache.spark.sql.{RandomDataGenerator, Row}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.expressions.{Ascending, BoundReference, Descending, NullsFirst, NullsLast, SortOrder, SortPrefix}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.tags.ExtendedSQLTest

/**
 * Test sorting. Many of the test cases generate random data and compares the sorted result with one
 * sorted by a reference implementation ([[ReferenceSort]]).
 */
@ExtendedSQLTest
class SortSuite extends SharedSparkSession {
  import testImplicits.newProductEncoder
  import testImplicits.localSeqToDatasetHolder

  test("basic sorting using ExternalSort") {

    val input = Seq(
      ("Hello", 4, 2.0),
      ("Hello", 1, 1.0),
      ("World", 8, 3.0)
    )

    checkAnswer(
      input.toDF("a", "b", "c"),
      (child: SparkPlan) => SortExec($"a".asc :: $"b".asc :: Nil,
        global = true, child = child),
      input.sortBy(t => (t._1, t._2)).map(Row.fromTuple),
      sortAnswers = false)

    checkAnswer(
      input.toDF("a", "b", "c"),
      (child: SparkPlan) => SortExec($"b".asc :: $"a".asc :: Nil,
        global = true, child = child),
      input.sortBy(t => (t._2, t._1)).map(Row.fromTuple),
      sortAnswers = false)
  }

  test("sorting all nulls") {
    checkThatPlansAgree(
      (1 to 100).map(v => Tuple1(v)).toDF().selectExpr("NULL as a"),
      (child: SparkPlan) =>
        GlobalLimitExec(10, SortExec($"a".asc :: Nil, global = true, child = child)),
      (child: SparkPlan) =>
        GlobalLimitExec(10, ReferenceSort($"a".asc :: Nil, global = true, child)),
      sortAnswers = false
    )
  }

  test("sort followed by limit") {
    checkThatPlansAgree(
      (1 to 100).map(v => Tuple1(v)).toDF("a"),
      (child: SparkPlan) =>
        GlobalLimitExec(10, SortExec($"a".asc :: Nil, global = true, child = child)),
      (child: SparkPlan) =>
        GlobalLimitExec(10, ReferenceSort($"a".asc :: Nil, global = true, child)),
      sortAnswers = false
    )
  }

  test("sorting does not crash for large inputs") {
    val sortOrder = $"a".asc :: Nil
    val stringLength = 1024 * 1024 * 2
    val df = Seq(Tuple1("a".repeat(stringLength)), Tuple1("b".repeat(stringLength))).toDF("a")
    checkThatPlansAgree(
      df.repartition(1),
      SortExec(sortOrder, global = true, _: SparkPlan, testSpillFrequency = 1),
      ReferenceSort(sortOrder, global = true, _: SparkPlan),
      sortAnswers = false
    )
  }

  test("sorting updates peak execution memory") {
    AccumulatorSuite.verifyPeakExecutionMemorySet(sparkContext, "unsafe external sort") {
      checkThatPlansAgree(
        (1 to 100).map(v => Tuple1(v)).toDF("a"),
        (child: SparkPlan) => SortExec($"a".asc :: Nil, global = true, child = child),
        (child: SparkPlan) => ReferenceSort($"a".asc :: Nil, global = true, child),
        sortAnswers = false)
    }
  }

  test("SPARK-33260: sort order is a Stream") {
    val input = Seq(
      ("Hello", 4, 2.0),
      ("Hello", 1, 1.0),
      ("World", 8, 3.0)
    )
    checkAnswer(
      input.toDF("a", "b", "c"),
      (child: SparkPlan) => SortExec(LazyList($"a".asc, $"b".asc, $"c".asc),
        global = true, child = child),
      input.sortBy(t => (t._1, t._2, t._3)).map(Row.fromTuple),
      sortAnswers = false)
  }

  test("SPARK-40089: decimal values sort correctly") {
    val input = Seq(
      BigDecimal("999999999999999999.50"),
      BigDecimal("1.11"),
      BigDecimal("999999999999999999.49")
    )
    // The range partitioner does the right thing. If there are too many
    // shuffle partitions the error might not always show up.
    withSQLConf("spark.sql.shuffle.partitions" -> "1") {
      val inputDf = spark.createDataFrame(sparkContext.parallelize(input.map(v => Row(v)), 1),
        StructType(StructField("a", DecimalType(20, 2)) :: Nil))
      checkAnswer(
        inputDf,
        (child: SparkPlan) => SortExec(Symbol("a").asc :: Nil, global = true, child = child),
        input.sorted.map(Row(_)),
        sortAnswers = false)
    }
  }

  test("SPARK-62609: UUID uses binary prefix comparisons but still compares tied suffixes") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      // Unsigned order crosses the sign bit in both halves of the UUID.
      val sorted = Seq(new UUID(0L, 0L), new UUID(0L, Long.MaxValue),
        new UUID(0L, Long.MinValue), new UUID(Long.MaxValue, 0L),
        new UUID(Long.MinValue, 0L), new UUID(-1L, -1L))
      val rows = Seq(4, 2, 5, 1, 0, 3).map(i => Row(sorted(i))) :+ Row(null)
      val df = spark.createDataFrame(
        sparkContext.parallelize(rows, 1), new StructType().add("id", UuidType))
      for (direction <- Seq(Ascending, Descending); nulls <- Seq(NullsFirst, NullsLast)) {
        def order(dt: DataType): SortOrder =
          SortOrder(BoundReference(0, dt, nullable = true), direction, nulls, Nil)
        val uuid = order(UuidType)
        val binary = order(BinaryType)
        assert(SortPrefixUtils.getPrefixComparator(uuid) eq
          SortPrefixUtils.getPrefixComparator(binary))
        assert(SortPrefix(uuid).nullValue == SortPrefix(binary).nullValue)
        assert(!SortPrefixUtils.canSortFullyWithPrefix(uuid))

        val keys = if (direction == Ascending) sorted else sorted.reverse
        val expected = if (nulls == NullsFirst) null +: keys else keys :+ null
        val orderById = SortOrder($"id", direction, nulls, Nil)
        checkAnswer(
          df,
          (child: SparkPlan) => SortExec(orderById :: Nil, global = true, child = child),
          expected.map(Row(_)),
          sortAnswers = false)
      }
    }
  }

  // An OBJECT with ties in its first attributes.
  private def sortedObjectType: DataType = SqlObjectType(Array(
    StructField("a", BooleanType),
    StructField("n", SqlObjectType(Array(StructField("b", ByteType)))),
    StructField("s", StringType)))

  // Test sorting on different data types
  for (
    dataType <- DataTypeTestUtils.atomicTypes ++ Set(NullType, sortedObjectType);
    nullable <- Seq(true, false);
    sortOrder <-
      Seq($"a".asc :: Nil, $"a".asc_nullsLast :: Nil, $"a".desc :: Nil,
        $"a".desc_nullsFirst :: Nil);
    randomDataGenerator <- RandomDataGenerator.forType(dataType, nullable)
  ) {
    test(s"sorting on $dataType with nullable=$nullable, sortOrder=$sortOrder") {
      val inputData = Seq.fill(1000)(randomDataGenerator())
      val inputDf = spark.createDataFrame(
        sparkContext.parallelize(Random.shuffle(inputData).map(v => Row(v))),
        StructType(StructField("a", dataType, nullable = true) :: Nil)
      )
      Seq(true, false).foreach { enableRadix =>
        withSQLConf(SQLConf.RADIX_SORT_ENABLED.key -> enableRadix.toString) {
          checkThatPlansAgree(
            inputDf,
            p => SortExec(sortOrder, global = true, p: SparkPlan, testSpillFrequency = 23),
            ReferenceSort(sortOrder, global = true, _: SparkPlan),
            sortAnswers = false
          )
        }
      }
    }
  }
}
