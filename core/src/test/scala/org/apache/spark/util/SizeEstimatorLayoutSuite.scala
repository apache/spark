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


package org.apache.spark.util

import java.lang.management.ManagementFactory

import scala.util.Try

import org.apache.spark.SparkFunSuite
import org.apache.spark.unsafe.types.{BinaryView, CalendarInterval, TimestampNanosVal, UTF8String, VariantVal}

/** A class with no fields of its own. */
class LayoutEmpty

/** A parent whose fields leave a gap after the header, and a child whose field fits in it. */
class LayoutParent {
  var a: Long = 0L
  var b: Byte = 0
}

class LayoutChild extends LayoutParent {
  var c: Byte = 0
}

class LayoutMixed {
  var r: AnyRef = _
  var i: Int = 0
  var s: Short = 0
  var d: Double = 0.0
  var z: Boolean = false
}

/**
 * Measures the bytes the running JVM allocates for an object or an array, independently of
 * SizeEstimator: the current thread's allocated-bytes counter (exact, from its TLAB) over many
 * allocations, less the same loop without them.
 */
object JvmAllocation {
  // Test-only: Unsafe.allocateInstance allocates one object of a class without running a
  // constructor, so any class can be measured.
  private val unsafe: sun.misc.Unsafe = {
    val f = classOf[sun.misc.Unsafe].getDeclaredField("theUnsafe")
    f.setAccessible(true)
    f.get(null).asInstanceOf[sun.misc.Unsafe]
  }
  private val threads =
    ManagementFactory.getThreadMXBean.asInstanceOf[com.sun.management.ThreadMXBean]
  private val count = 4096
  private val kept = new Array[AnyRef](count)

  private def allocated(make: () => AnyRef, n: Int): Long = {
    val before = threads.getCurrentThreadAllocatedBytes
    var i = 0
    while (i < n) {
      kept(i) = make()
      i += 1
    }
    threads.getCurrentThreadAllocatedBytes - before
  }

  /** The bytes of one object that `make` allocates (it must allocate exactly one). */
  def bytesPerAllocation(make: () => AnyRef): Long = {
    // The smallest of a few runs, after warm-up: a GC or the JIT can only add to a run.
    (0 until 3).foreach(_ => allocated(make, count))
    val sizes = (0 until 5).map { _ =>
      math.round((allocated(make, count) - allocated(make, 0)).toDouble / count)
    }
    java.util.Arrays.fill(kept, null)
    sizes.min
  }

  def instanceSize(cls: Class[_]): Long = bytesPerAllocation(() => unsafe.allocateInstance(cls))
}

/**
 * Checks SizeEstimator's layout helpers (shallowSize, referenceSize, arrayLayout) against the
 * bytes the running JVM allocates, in whichever layout it has: run the suite with
 * -XX:-UseCompressedOops to check the layout of heaps of 32 GB or more (8-byte pointers).
 */
class SizeEstimatorLayoutSuite extends SparkFunSuite {

  test("shallowSize is the size of the JVM's objects") {
    val classes = Seq[Class[_]](classOf[Object], classOf[LayoutEmpty], classOf[LayoutParent],
      classOf[LayoutChild], classOf[LayoutMixed], classOf[java.lang.Long],
      classOf[java.lang.Integer], classOf[java.lang.Short], classOf[java.lang.Double],
      classOf[java.lang.Float], classOf[java.lang.Boolean], classOf[BigDecimal],
      classOf[java.math.BigDecimal], classOf[java.math.BigInteger], classOf[UTF8String],
      classOf[VariantVal], classOf[BinaryView], classOf[CalendarInterval],
      classOf[TimestampNanosVal]) ++
      Try(Utils.classForName[AnyRef]("scala.collection.mutable.HashSet$Node",
        initialize = false)).toOption
    for (cls <- classes) {
      val (helper, real) = (SizeEstimator.shallowSize(cls), JvmAllocation.instanceSize(cls))
      logInfo(s"${cls.getName}: shallowSize $helper, allocated $real")
      assert(helper == real, s"${cls.getName}: shallowSize $helper, allocated $real")
    }
    // The child's field fits in its parent's gap: no bigger than the parent.
    assert(SizeEstimator.shallowSize(classOf[LayoutChild]) ==
      SizeEstimator.shallowSize(classOf[LayoutParent]))
  }

  test("arrayLayout and referenceSize are the JVM's array layout") {
    for (length <- Seq(0, 1, 3, 7, 8, 100)) {
      for ((arrayClass, make) <- Seq[(Class[_], () => AnyRef)](
          (classOf[Array[Byte]], () => new Array[Byte](length)),
          (classOf[Array[Short]], () => new Array[Short](length)),
          (classOf[Array[Int]], () => new Array[Int](length)),
          (classOf[Array[Long]], () => new Array[Long](length)),
          (classOf[Array[AnyRef]], () => new Array[AnyRef](length)))) {
        val (helper, real) =
          (SizeEstimator.arraySize(arrayClass, length), JvmAllocation.bytesPerAllocation(make))
        assert(helper == real, s"${arrayClass.getName} of $length: arraySize $helper, real $real")
      }
    }
    val pointers = SizeEstimator.arraySize(classOf[Array[AnyRef]], 64) -
      SizeEstimator.arraySize(classOf[Array[AnyRef]], 0)
    assert(SizeEstimator.referenceSize * 64 == pointers)
    assert(SizeEstimator.referenceSize == (if (compressedOops) 4 else 8))
  }

  // Whether the running JVM uses compressed oops, as its own option says.
  private def compressedOops: Boolean = ManagementFactory
    .getPlatformMXBean(classOf[com.sun.management.HotSpotDiagnosticMXBean])
    .getVMOption("UseCompressedOops").getValue.toBoolean
}
