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

import org.apache.datasketches.kll.{KllDoublesSketch, KllFloatsSketch, KllLongsSketch, KllSketch}
import org.apache.datasketches.memory.Memory

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.BoundReference
import org.apache.spark.sql.types.BinaryType

class KllMergeAggSuite extends SparkFunSuite {

  private val types = Seq("bigint", "float", "double")

  // Sketch bytes in order, with None for a NULL.
  private type Rows = Seq[Option[Array[Byte]]]

  // A sketch over [0, n). It compacts iff n > k, and n = 0 gives an empty sketch.
  private def sketch(t: String, k: Int, n: Int): Array[Byte] = t match {
    case "bigint" =>
      val s = KllLongsSketch.newHeapInstance(k)
      (0 until n).foreach(i => s.update(i.toLong))
      s.toByteArray
    case "float" =>
      val s = KllFloatsSketch.newHeapInstance(k)
      (0 until n).foreach(i => s.update(i.toFloat))
      s.toByteArray
    case "double" =>
      val s = KllDoublesSketch.newHeapInstance(k)
      (0 until n).foreach(i => s.update(i.toDouble))
      s.toByteArray
  }

  private def heapify(t: String, bytes: Any): KllSketch = {
    val mem = Memory.wrap(bytes.asInstanceOf[Array[Byte]])
    t match {
      case "bigint" => KllLongsSketch.heapify(mem)
      case "float" => KllFloatsSketch.heapify(mem)
      case "double" => KllDoublesSketch.heapify(mem)
    }
  }

  private def newAgg(t: String, lowestCompactingK: Boolean): KllMergeAggBase[_ <: KllSketch] = {
    val child = BoundReference(0, BinaryType, nullable = true)
    t match {
      case "bigint" => KllMergeAggBigint(child, lowestCompactingK = lowestCompactingK)
      case "float" => KllMergeAggFloat(child, lowestCompactingK = lowestCompactingK)
      case "double" => KllMergeAggDouble(child, lowestCompactingK = lowestCompactingK)
    }
  }

  // Updates one buffer per partition with its rows in order, sends each buffer through serialize
  // and deserialize, and merges them in order. Returns the result.
  private def updateAndMerge(
      t: String,
      lowestCompactingK: Boolean,
      partitions: Seq[Rows]): KllSketch =
    heapify(t, updateAndMerge(newAgg(t, lowestCompactingK), partitions))

  private def updateAndMerge[T <: KllSketch](
      agg: KllMergeAggBase[T],
      partitions: Seq[Rows]): Any = {
    val partials = partitions.map { rows =>
      val buffer = rows.foldLeft(agg.createAggregationBuffer()) { (buffer, row) =>
        agg.update(buffer, InternalRow(row.orNull))
      }
      agg.deserialize(agg.serialize(buffer))
    }
    val merged = partials.foldLeft(agg.createAggregationBuffer())((b, p) => agg.merge(b, p))
    agg.eval(merged)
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
        order.slice(from, until).map { case (k, n) => Option(sketch(t, k, n)) }
      }
      val merged = updateAndMerge(t, lowestCompactingK = true, partitions)
      assert((merged.getK, merged.getN) == ((k, inputs.map(_._2.toLong).sum)), (t, order, cuts))
    }
  }

  test("SPARK-61368: a buffer without input is serialized as zero bytes with the conf on, " +
      "and as an empty sketch with it off") {
    for (t <- types; on <- Seq(true, false)) {
      val agg = newAgg(t, on)
      val serialized = agg.serialize(None)
      if (on) {
        assert(serialized.isEmpty, t)
        assert(agg.deserialize(serialized).isEmpty, t)
      } else {
        // With the conf off, it is an empty sketch with the default k, as before.
        val sketch = heapify(t, serialized)
        assert(sketch.isEmpty && sketch.getK == 200, t)
      }
      // The result without input is an empty sketch with the default k.
      val result = heapify(t, agg.eval(None))
      assert(result.isEmpty && result.getK == 200, (t, on))
    }
  }
}
