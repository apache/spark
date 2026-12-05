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

package org.apache.spark.sql.catalyst.expressions.aggregate

import org.apache.datasketches.kll.KllSketch

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.BoundReference
import org.apache.spark.sql.types.BinaryType

class KllMergeAggSuite extends SparkFunSuite {

  private val types = Seq("bigint", "float", "double")

  // Sketch bytes in order, with None for a NULL.
  private type Rows = Seq[Option[Array[Byte]]]

  // `smallestK` is true for the k rule, which is the legacy conf off.
  private def newAgg(t: String, smallestK: Boolean): KllMergeAggBase[_ <: KllSketch] = {
    val child = BoundReference(0, BinaryType, nullable = true)
    t match {
      case "bigint" => KllMergeAggBigint(child, legacyFirstInputK = !smallestK)
      case "float" => KllMergeAggFloat(child, legacyFirstInputK = !smallestK)
      case "double" => KllMergeAggDouble(child, legacyFirstInputK = !smallestK)
    }
  }

  // Updates one buffer per partition with its rows in order, sends each buffer through serialize
  // and deserialize, and merges them in order. Returns the result.
  private def updateAndMerge(
      t: String,
      smallestK: Boolean,
      partitions: Seq[Rows]): KllSketch =
    KllSketchTestUtils.heapify(t, updateAndMerge(newAgg(t, smallestK), partitions))

  private def updateAndMerge[T <: KllSketch](
      agg: KllMergeAggBase[T],
      partitions: Seq[Rows]): Array[Byte] = {
    val partials = partitions.map { rows =>
      val buffer = rows.foldLeft(agg.createAggregationBuffer()) { (buffer, row) =>
        agg.update(buffer, InternalRow(row.orNull))
      }
      agg.deserialize(agg.serialize(buffer))
    }
    val merged = partials.foldLeft(agg.createAggregationBuffer())((b, p) => agg.merge(b, p))
    agg.eval(merged).asInstanceOf[Array[Byte]]
  }

  test("SPARK-61368: every order and partitioning of the inputs gives the same k") {
    // (k, n) of each input, with n = 0 for an empty sketch, and the expected k.
    val cases: Seq[(Seq[(Int, Int)], Int)] = Seq(
      Seq((10, 0), (20, 5), (30, 0), (40, 5)) -> 20,
      Seq((10, 7), (20, 4), (100, 200)) -> 10,
      Seq((10, 0), (30, 0), (25, 0)) -> 10,
      Seq((1000, 3000), (8, 3), (200, 0), (400, 800)) -> 8)
    for (t <- types; (inputs, k) <- cases; order <- inputs.permutations;
        cuts <- (1 until inputs.size).toSet.subsets()) {
      // The partitions are the order split at the cut positions.
      val bounds = 0 +: cuts.toSeq.sorted :+ order.size
      val partitions = bounds.zip(bounds.tail).map { case (from, until) =>
        order.slice(from, until).map { case (k, n) => Option(KllSketchTestUtils.sketch(t, k, n)) }
      }
      val merged = updateAndMerge(t, smallestK = true, partitions)
      assert((merged.getK, merged.getN) == ((k, inputs.map(_._2.toLong).sum)), (t, order, cuts))
    }
  }

  test("SPARK-61368: a buffer without input is serialized as zero bytes with the k rule, " +
      "and as an empty sketch with the legacy conf on") {
    for (t <- types; smallestK <- Seq(true, false)) {
      val agg = newAgg(t, smallestK)
      val serialized = agg.serialize(None)
      if (smallestK) {
        assert(serialized.isEmpty, t)
        assert(agg.deserialize(serialized).isEmpty, t)
      } else {
        // With the legacy conf on, it is an empty sketch with the default k, as before.
        val sketch = KllSketchTestUtils.heapify(t, serialized)
        assert(sketch.isEmpty && sketch.getK == 200, t)
      }
      // The result without input is an empty sketch with the default k.
      val result = KllSketchTestUtils.heapify(t, agg.eval(None).asInstanceOf[Array[Byte]])
      assert(result.isEmpty && result.getK == 200, (t, smallestK))
    }
  }
}
