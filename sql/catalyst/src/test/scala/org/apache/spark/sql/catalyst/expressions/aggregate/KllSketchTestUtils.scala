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

// Builds and reads KLL sketches of type "bigint", "float" or "double".
object KllSketchTestUtils {

  // A sketch over [from, from + n). It compacts iff n > k, and n = 0 gives an empty sketch.
  def sketch(t: String, k: Int, n: Int, from: Int = 0): Array[Byte] = t match {
    case "bigint" =>
      val s = KllLongsSketch.newHeapInstance(k)
      (from until from + n).foreach(i => s.update(i.toLong))
      s.toByteArray
    case "float" =>
      val s = KllFloatsSketch.newHeapInstance(k)
      (from until from + n).foreach(i => s.update(i.toFloat))
      s.toByteArray
    case "double" =>
      val s = KllDoublesSketch.newHeapInstance(k)
      (from until from + n).foreach(i => s.update(i.toDouble))
      s.toByteArray
  }

  def heapify(t: String, bytes: Array[Byte]): KllSketch = {
    val mem = Memory.wrap(bytes)
    t match {
      case "bigint" => KllLongsSketch.heapify(mem)
      case "float" => KllFloatsSketch.heapify(mem)
      case "double" => KllDoublesSketch.heapify(mem)
    }
  }
}
