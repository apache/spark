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


package org.apache.spark.sql.execution.aggregate

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Add, ArrayRepeat, Ascending, AttributeReference, BoundReference, Cast, Coalesce, Concat, CreateArray, CreateMap, CreateNamedStruct, CreateSqlObject, Expression, GenericInternalRow, GetStructField, KnownNotNull, Literal, NamedLambdaVariable, SortOrder, UnaryExpression, UnsafeArrayData, UnsafeMapData, UnsafeProjection, UnsafeRow, UserDefinedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AccountedSize, BufferElementSizer, BufferSizeAccountedAggregate, BufferValueSharing, CollectList, CollectSet, TypedImperativeAggregate}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData, UuidUtils}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.{BinaryView, CalendarInterval, TimestampNanosVal, UTF8String, VariantVal}
import org.apache.spark.util.{SizeEstimator, Utils}

/**
 * Checks the buffer size accounting of collect_list and collect_set against ground truth: every
 * object the buffer references, counted once, at the size the running JVM gives it (read from
 * Unsafe field and array offsets, independently of SizeEstimator and of the sizer's own layout
 * model). The accounting must never exceed it (it is a lower bound), and must reach at least the
 * floor each check states: usually 95% for strings, binary values and the structs, arrays and
 * maps of them, and 85% for boxed primitives and the containers of decimals, timestamps or
 * intervals, whose buffers' spare capacity it can't see (90% and 80% with 8-byte pointers).
 * collect_set of decimals with a fraction has a floor of 65%, for the string JDK 17 caches in
 * them. Values that count 0 by design (shared through a literal, a user-defined function or
 * array_repeat, and booleans, bytes and nulls) are checked against the upper bound only. It
 * checks the layout the running JVM has: run it with -XX:-UseCompressedOops to check the layout
 * of heaps of 32 GB or more.
 */
class BufferSizeAccountingSuite extends SparkFunSuite {

  // With 8-byte pointers (-XX:-UseCompressedOops, the layout of heaps of 32 GB or more) the floors
  // are lower, but the lower bound is the same: 8-byte pointers double the container capacity the
  // accounting leaves out, an ArrayBuffer's spare slots and the table a merged set gets. In the
  // closest cases that is the whole gap: ints merged into a list of capacity 16384,
  // (16384 - 10000) x 8 bytes (0.825); strings merged into a set with 8192 table slots,
  // (8192 - 16) x 8 bytes (0.921).
  private def compressedOops: Boolean = JvmLayout.pointer == 4
  private def stringFloor: Double = if (compressedOops) 0.95 else 0.90
  private def primitiveFloor: Double = if (compressedOops) 0.85 else 0.80

  /** The JVM's own object layout, for the ground truth. */
  private object JvmLayout {
    // Test-only: Unsafe gives the field and array offsets the running JVM really uses.
    private val unsafe: sun.misc.Unsafe = {
      val f = classOf[sun.misc.Unsafe].getDeclaredField("theUnsafe")
      f.setAccessible(true)
      f.get(null).asInstanceOf[sun.misc.Unsafe]
    }
    val pointer: Long = unsafe.arrayIndexScale(classOf[Array[AnyRef]]).toLong
    private val layouts = mutable.HashMap[Class[_], (Long, Seq[Long])]()

    private def fieldBytes(t: Class[_]): Long = {
      if (!t.isPrimitive) {
        pointer
      } else if (t == java.lang.Long.TYPE || t == java.lang.Double.TYPE) {
        8L
      } else if (t == java.lang.Integer.TYPE || t == java.lang.Float.TYPE) {
        4L
      } else if (t == java.lang.Short.TYPE || t == java.lang.Character.TYPE) {
        2L
      } else {
        1L
      }
    }

    // An object's size (its last field's end, aligned to 8), and the offsets of the reference
    // fields to follow. They are read through Unsafe, so that JDK internals that aren't open to
    // tests (java.math's BigDecimal and BigInteger) are followed too.
    private def layout(cls: Class[_]): (Long, Seq[Long]) =
      layouts.getOrElseUpdate(cls, {
        var end = unsafe.arrayBaseOffset(classOf[Array[Byte]]) - 4L
        val refs = mutable.ArrayBuffer[Long]()
        var c: Class[_] = cls
        while (c != null) {
          c.getDeclaredFields.filterNot(f =>
              java.lang.reflect.Modifier.isStatic(f.getModifiers)).foreach { f =>
            val offset = unsafe.objectFieldOffset(f)
            end = math.max(end, offset + fieldBytes(f.getType))
            if (!f.getType.isPrimitive) refs += offset
          }
          c = c.getSuperclass
        }
        ((end + 7) / 8 * 8, refs.toSeq)
      })

    def shell(cls: Class[_]): Long = layout(cls)._1

    private val threads = java.lang.management.ManagementFactory.getThreadMXBean
      .asInstanceOf[com.sun.management.ThreadMXBean]

    /**
     * The bytes the JVM allocates for one object of class `cls`: the thread's allocated-bytes
     * counter over many `allocateInstance` calls, less the same loop without them, the smallest
     * of a few runs (a GC or the JIT can only add).
     */
    def allocatedSize(cls: Class[_]): Long = {
      val kept = new Array[AnyRef](4096)
      def allocated(n: Int): Long = {
        val before = threads.getCurrentThreadAllocatedBytes
        var i = 0
        while (i < n) {
          kept(i) = unsafe.allocateInstance(cls)
          i += 1
        }
        threads.getCurrentThreadAllocatedBytes - before
      }
      (0 until 3).foreach(_ => allocated(kept.length))
      (0 until 5).map(_ =>
        math.round((allocated(kept.length) - allocated(0)).toDouble / kept.length)).min
    }

    /** The bytes of everything reachable from `root`, each object once. Enum constants and
     * classes are JVM-wide, not the buffer's, and count 0. */
    def retained(root: AnyRef): Long = {
      val seen = new java.util.IdentityHashMap[AnyRef, AnyRef]()
      val stack = mutable.Stack[AnyRef](root)
      var bytes = 0L
      while (stack.nonEmpty) {
        val obj = stack.pop()
        if (obj != null && !obj.isInstanceOf[java.lang.Enum[_]] && !obj.isInstanceOf[Class[_]] &&
            !seen.containsKey(obj)) {
          seen.put(obj, obj)
          val cls = obj.getClass
          if (cls.isArray) {
            val length = java.lang.reflect.Array.getLength(obj)
            bytes += (unsafe.arrayBaseOffset(cls) +
              length.toLong * unsafe.arrayIndexScale(cls) + 7) / 8 * 8
            if (!cls.getComponentType.isPrimitive) {
              obj.asInstanceOf[Array[AnyRef]].foreach(stack.push)
            }
          } else {
            val (size, refs) = layout(cls)
            bytes += size
            refs.foreach(offset => stack.push(unsafe.getObject(obj, offset)))
          }
        }
      }
      bytes
    }
  }

  // Builds `buffers` buffers of one aggregate, accounted as ObjectAggregationIterator does: the
  // accounted bytes plus the empty buffers the aggregate starts from, which accounting leaves out.
  // The baseline is what the buffers retain together, so a box they share counts once.
  private def check[T <: AnyRef](
      name: String,
      agg: TypedImperativeAggregate[T] with BufferSizeAccountedAggregate,
      floor: Double,
      buffers: Int = 1)(build: (TypedImperativeAggregate[T], T) => T): Unit = {
    val size = new AccountedSize
    agg.startBufferAccounting(size)
    val built = Array.fill[AnyRef](buffers)(build(agg, agg.createAggregationBuffer()))
    agg.stopBufferAccounting()
    val accounted = size.bytes + buffers * JvmLayout.retained(agg.createAggregationBuffer())
    val baseline = JvmLayout.retained(built) - JvmLayout.retained(new Array[AnyRef](buffers))
    val ratio = accounted.toDouble / baseline
    logInfo(f"$name: accounted $accounted, baseline $baseline, ratio $ratio%.3f")
    assert(ratio <= 1.0, s"$name: accounted $accounted > baseline $baseline")
    assert(ratio >= floor, s"$name: accounted $accounted < $floor x baseline $baseline")
  }

  private def update[T](agg: TypedImperativeAggregate[T], buffer: T, values: Iterable[Any]): T =
    values.foldLeft(buffer)((b, v) => agg.update(b, InternalRow(v)))

  // Final mode: merges partial buffers that went through serialize, a copy of the bytes (as
  // UnsafeRow.getBinary makes) and deserialize, so their values are views into those bytes. The
  // partials are built without accounting, as by another task: by `producer`, or else by a copy
  // of the aggregate.
  private def mergePartials[T](
      agg: TypedImperativeAggregate[T],
      buffer: T,
      partials: Seq[Seq[Any]],
      producer: Option[TypedImperativeAggregate[T]] = None): T = {
    val partialAgg = producer.getOrElse(agg.withNewMutableAggBufferOffset(0)
      .asInstanceOf[TypedImperativeAggregate[T]])
    partials.foldLeft(buffer) { (b, values) =>
      val bytes = partialAgg.serialize(update(partialAgg, partialAgg.createAggregationBuffer(),
        values))
      agg.merge(b, agg.deserialize(bytes.clone()))
    }
  }

  private val pad = "v" * 40
  private def strings(id: Int, n: Int): Seq[Any] =
    (0 until n).map(i => UTF8String.fromString(f"$id%06d-$i%05d-$pad"))

  private def collectList(dataType: DataType): CollectList =
    CollectList(BoundReference(0, dataType, nullable = true))
  private def collectSet(dataType: DataType): CollectSet =
    CollectSet(BoundReference(0, dataType, nullable = true))

  test("SPARK-62487: accounting is off unless started, and stops when stopped") {
    val list = collectList(StringType)
    val set = collectSet(StringType)
    // Fresh instances, as every other operator and a flag-off ObjectHashAggregate use them.
    var listBuffer = mergePartials(list, update(list, list.createAggregationBuffer(),
      strings(0, 100)), Seq(strings(1, 100)))
    var setBuffer = mergePartials(set, update(set, set.createAggregationBuffer(),
      strings(0, 100)), Seq(strings(1, 100)))

    // Both add to the one size of their operator.
    val size = new AccountedSize
    list.startBufferAccounting(size)
    set.startBufferAccounting(size)
    listBuffer = update(list, listBuffer, strings(2, 10))
    val listBytes = size.bytes
    setBuffer = update(set, setBuffer, strings(2, 10))
    val bytes = size.bytes
    assert(listBytes > 0 && bytes > listBytes)

    list.stopBufferAccounting()
    set.stopBufferAccounting()
    mergePartials(list, update(list, listBuffer, strings(3, 10)), Seq(strings(4, 10)))
    mergePartials(set, update(set, setBuffer, strings(3, 10)), Seq(strings(4, 10)))
    assert(size.bytes == bytes)

    // Each ObjectAggregationIterator gets copies of the aggregates, which start off.
    list.startBufferAccounting(size)
    val copy = list.withNewMutableAggBufferOffset(1).asInstanceOf[CollectList]
    update(copy, copy.createAggregationBuffer(), strings(5, 10))
    list.stopBufferAccounting()
    assert(size.bytes == bytes)
  }

  test("SPARK-62487: collect_list accounting of copied values (Partial and Complete)") {
    check("strings", collectList(StringType), stringFloor)(update(_, _, strings(0, 10000)))
    check("strings with 20 values of 512 KB", collectList(StringType), stringFloor) {
      update(_, _, strings(0, 10000) ++
        (0 until 20).map(i => UTF8String.fromString(s"$i" + "x" * (512 * 1024))))
    }
    // Only the slots count, and 8192 values fill the buffer's capacity, which accounting doesn't
    // see: the floor applies to them too.
    check("small longs (cached)", collectList(LongType), primitiveFloor) {
      update(_, _, (0 until 8192).map(i => (i % 100).toLong))
    }
    check("longs", collectList(LongType), primitiveFloor) {
      update(_, _, (0 until 10000).map(_ * 1000000L))
    }
    check("decimals", collectList(DecimalType(10, 2)), primitiveFloor) {
      update(_, _, (0 until 10000).map(i => Decimal(i * 100L + 7, 10, 2)))
    }
    check("binary", collectList(BinaryType), stringFloor) {
      update(_, _, (0 until 10000).map(i => f"$i%06d-$pad".getBytes))
    }
    val structType = StructType(Seq(StructField("a", LongType), StructField("b", StringType)))
    val toUnsafe = UnsafeProjection.create(structType)
    check("UnsafeRow structs", collectList(structType), stringFloor) {
      update(_, _, (0 until 10000).map(i => toUnsafe(InternalRow(i * 1000000L,
        UTF8String.fromString(f"$i%06d-$pad"))).copy()))
    }
    // A struct or array built by an expression (struct(...), array(...)) is a generic one.
    check("GenericInternalRow structs", collectList(structType), stringFloor) {
      update(_, _, (0 until 10000).map(i => new GenericInternalRow(Array[Any](i * 1000000L,
        UTF8String.fromString(f"$i%06d-$pad")))))
    }
    check("GenericArrayData arrays", collectList(ArrayType(StringType)), stringFloor) {
      update(_, _, (0 until 3000).map(i => new GenericArrayData(Array[Any](
        UTF8String.fromString(f"$i%06d-a-$pad"), UTF8String.fromString(f"$i%06d-b-$pad")))))
    }
  }

  test("SPARK-62487: collect_list accounting of merged partial buffers (Final and PartialMerge)") {
    for ((partials, perPartial) <- Seq((10000, 1), (2000, 5), (500, 20), (100, 100), (20, 500),
        (5, 2000))) {
      check(s"strings, $partials partials x $perPartial", collectList(StringType), stringFloor) {
        mergePartials(_, _, (0 until partials).map(strings(_, perPartial)))
      }
    }
    check("strings with values of 512 KB, 501 partials x 20", collectList(StringType),
        stringFloor) {
      mergePartials(_, _, (strings(1, 10000) ++ (0 until 20).map(i =>
        UTF8String.fromString(s"$i" + "x" * (512 * 1024)))).grouped(20).toSeq)
    }
    check("longs, 500 partials x 20", collectList(LongType), primitiveFloor) {
      mergePartials(_, _, (0 until 500).map(p => (0 until 20).map(i => (p * 20 + i) * 1000000L)))
    }
    val structType = StructType(Seq(StructField("a", LongType), StructField("b", StringType)))
    val toUnsafe = UnsafeProjection.create(structType)
    check("structs, 500 partials x 20", collectList(structType), stringFloor) {
      mergePartials(_, _, (0 until 500).map(p => (0 until 20).map(i => toUnsafe(InternalRow(
        i.toLong, UTF8String.fromString(f"$p%06d-$i%05d-$pad"))).copy())))
    }
  }

  test("SPARK-62487: merges count values when the child is unbound (Final and PartialMerge)") {
    // AggregationIterator binds only Partial and Complete functions, so Final and PartialMerge
    // ones keep an AttributeReference child. BufferValueSharing doesn't take it for an input
    // column, so their sizers count 0 for the values `update` would keep uncopied; merges must
    // count them anyway, since a partial buffer's bytes make them new. The partials are built
    // with a bound column, as the Partial aggregate of another task builds them.
    for ((dataType, floor) <- Seq[(DataType, Double)]((LongType, primitiveFloor),
        (DecimalType(10, 2), primitiveFloor), (DecimalType(38, 0), primitiveFloor),
        (BinaryType, stringFloor))) {
      val unbound = AttributeReference("v", dataType)()
      assert(BufferValueSharing.mayShareValues(unbound), dataType)
      val partials = (0 until 500).map(p => (0 until 20).map(i => valueOf(dataType, p * 20 + i)))
      check(s"collect_list of $dataType, unbound child, 500 partials x 20", CollectList(unbound),
          floor) {
        mergePartials(_, _, partials, Some(collectList(dataType)))
      }
      check(s"collect_set of $dataType, unbound child, 500 partials x 20", CollectSet(unbound),
          floor) {
        mergePartials(_, _, partials, Some(collectSet(dataType)))
      }
    }
  }

  test("SPARK-62487: collect_set accounting in every mode") {
    check("strings, copied", collectSet(StringType), stringFloor)(update(_, _, strings(0, 10000)))
    check("strings, copied, with duplicates", collectSet(StringType), stringFloor) {
      update(_, _, strings(0, 5000) ++ strings(0, 5000))
    }
    for (n <- Seq(13, 3000, 6145, 12289)) {
      check(s"$n longs, copied", collectSet(LongType), primitiveFloor) {
        update(_, _, (0 until n).map(_ * 1000000L))
      }
    }
    check("binary, copied", collectSet(BinaryType), stringFloor) {
      update(_, _, (0 until 3000).map(i => f"$i%06d-$pad".getBytes))
    }
    check("collated strings, copied", collectSet(StringType("UTF8_LCASE")), stringFloor) {
      update(_, _, strings(0, 3000))
    }
    for ((partials, perPartial) <- Seq((200, 250), (500, 20), (1, 5000))) {
      check(s"strings, $partials partials x $perPartial", collectSet(StringType), stringFloor) {
        mergePartials(_, _, (0 until partials).map(strings(_, perPartial)))
      }
    }
    // Each value in two partials: half of each partial's values are new.
    check("strings, 500 partials x 20, half new", collectSet(StringType), stringFloor) {
      mergePartials(_, _, (0 until 500).map(p => (0 until 20).map(i =>
        UTF8String.fromString(f"${p * 10 + i}%08d-$pad"))))
    }
    // Collated: the merged values are copied into CollationKeyedElement wrappers.
    check("collated strings, 200 partials x 250", collectSet(StringType("UTF8_LCASE")),
        stringFloor) {
      mergePartials(_, _, (0 until 200).map(strings(_, 250)))
    }
    check("collated strings, 500 partials x 20, half new", collectSet(StringType("UTF8_LCASE")),
        stringFloor) {
      mergePartials(_, _, (0 until 500).map(p => (0 until 20).map(i =>
        UTF8String.fromString(f"${p * 10 + i}%08d-$pad"))))
    }
    check("longs, 500 partials x 20, half new", collectSet(LongType), primitiveFloor) {
      mergePartials(_, _, (0 until 500).map(p => (0 until 20).map(i =>
        (p * 10 + i) * 1000000L)))
    }
  }

  test("SPARK-62487: collated values whose keys fill the key projection's buffer") {
    // The collation key of a 25-32 byte string fills the key projection's initial buffer exactly,
    // so each key must still get an array of its own: the accounted merge (`add`) hashes a
    // partial's wrappers again, and the sizer counts each wrapper's key.
    def s30(p: Int, i: Int): Any = UTF8String.fromString(f"p$p%03d-i$i%03d-" + "x" * 20)
    val partials = (0 until 3).map(p => (0 until 100).map(i => s30(p, i)))
    for (accounting <- Seq(false, true)) {
      val set = collectSet(StringType("UTF8_LCASE"))
      if (accounting) set.startBufferAccounting(new AccountedSize)
      val numValues = mergePartials(set, set.createAggregationBuffer(), partials).size
      set.stopBufferAccounting()
      assert(numValues == 300, s"accounting $accounting")
    }
    check("collated 30-byte strings, copied", collectSet(StringType("UTF8_LCASE")), stringFloor) {
      update(_, _, (0 until 3000).map(i => UTF8String.fromString(f"$i%06d-" + "y" * 23)))
    }
    check("collated 30-byte strings, 3 partials x 100", collectSet(StringType("UTF8_LCASE")),
        stringFloor) {
      mergePartials(_, _, partials)
    }
  }

  test("SPARK-62487: accounting of array and map values, copied and merged") {
    val arrayType = ArrayType(StringType)
    val mapType = MapType(StringType, LongType)
    val toUnsafe = UnsafeProjection.create(Array[DataType](arrayType, mapType))
    def string(i: Int, part: String): UTF8String = UTF8String.fromString(f"$i%06d-$part-$pad")
    def genericMap(i: Int): ArrayBasedMapData = new ArrayBasedMapData(
      new GenericArrayData(Array[Any](string(i, "k"), string(i, "l"))),
      new GenericArrayData(Array[Any](i * 1000000L, i * 1000000L + 1)))
    // An array and a map column: views into a row's bytes, which the aggregate copies.
    def row(i: Int): UnsafeRow = toUnsafe(InternalRow(
      new GenericArrayData(Array[Any](string(i, "a"), string(i, "b"))), genericMap(i))).copy()
    def unsafeArrays(from: Int, n: Int): Seq[Any] = (from until from + n).map(row(_).getArray(0))
    def unsafeMaps(from: Int, n: Int): Seq[Any] = (from until from + n).map(row(_).getMap(1))
    // A map built by an expression (map(...), map_from_arrays) is an ArrayBasedMapData.
    def genericMaps(from: Int, n: Int): Seq[Any] = (from until from + n).map(genericMap)
    for ((name, dataType, values) <- Seq[(String, DataType, (Int, Int) => Seq[Any])](
        ("UnsafeArrayData arrays", arrayType, unsafeArrays),
        ("UnsafeMapData maps", mapType, unsafeMaps),
        ("ArrayBasedMapData maps", mapType, genericMaps))) {
      check(s"collect_list of $name, copied", collectList(dataType), stringFloor) {
        update(_, _, values(0, 3000))
      }
      check(s"collect_list of $name, 500 partials x 20", collectList(dataType), stringFloor) {
        mergePartials(_, _, (0 until 500).map(p => values(p * 20, 20)))
      }
    }
    // collect_set doesn't take maps.
    check("collect_set of UnsafeArrayData arrays, copied", collectSet(arrayType), stringFloor) {
      update(_, _, unsafeArrays(0, 3000))
    }
    check("collect_set of UnsafeArrayData arrays, 500 partials x 20", collectSet(arrayType),
        stringFloor) {
      mergePartials(_, _, (0 until 500).map(p => unsafeArrays(p * 20, 20)))
    }
  }

  test("SPARK-62487: accounting of ints, doubles and floats, and of null values") {
    // The sizer has its own branches for these types: unshared boxes, no backing array.
    for ((dataType, value) <- Seq[(DataType, Int => Any)](
        (IntegerType, i => i * 1000 + 1000),
        (DateType, i => i + 1000),
        (DoubleType, i => i * 1.5),
        (FloatType, i => i * 1.5f))) {
      check(s"$dataType, copied", collectList(dataType), primitiveFloor) {
        update(_, _, (0 until 10000).map(value))
      }
      check(s"$dataType, 500 partials x 20", collectList(dataType), primitiveFloor) {
        mergePartials(_, _, (0 until 500).map(p => (0 until 20).map(i => value(p * 20 + i))))
      }
      check(s"$dataType set, copied", collectSet(dataType), primitiveFloor) {
        update(_, _, (0 until 10000).map(value))
      }
      check(s"$dataType set, 500 partials x 20", collectSet(dataType), primitiveFloor) {
        mergePartials(_, _, (0 until 500).map(p => (0 until 20).map(i => value(p * 20 + i))))
      }
    }
    // RESPECT NULLS keeps nulls, which take a slot and no box. 512 partials of 16 values fill
    // the merged buffer's capacity, so the floor applies to them too.
    for (dataType <- Seq(DoubleType, LongType, IntegerType, StringType)) {
      def respectNulls: CollectList =
        CollectList(BoundReference(0, dataType, nullable = true), ignoreNulls = false)
      def value(i: Int): Any = if (i % 10 != 0) null else dataType match {
        case DoubleType => i * 1.5
        case LongType => i * 1000000L
        case IntegerType => i * 1000 + 1000
        case StringType => UTF8String.fromString(f"$i%06d-$pad")
      }
      val floor = if (dataType == StringType) stringFloor else primitiveFloor
      check(s"$dataType, 90% null, copied", respectNulls, floor) {
        update(_, _, (0 until 8192).map(value))
      }
      check(s"$dataType, 90% null, 512 partials x 16", respectNulls, floor) {
        mergePartials(_, _, (0 until 512).map(p => (0 until 16).map(i => value(p * 16 + i))))
      }
    }
  }

  test("SPARK-62487: ints in the JVM's Integer cache count 0, wherever its top is") {
    // -XX:AutoBoxCacheMax raises the top of the Integer cache, whose boxes all rows then share.
    // The values repeat: with a cache that holds them (as with -XX:AutoBoxCacheMax=20000) the
    // buffers keep a box for each distinct value only, which the checks hold to the upper bound;
    // without one, every value has its own box and the checks have the usual floor.
    val values = (0 until 10000).map(i => 128 + (i % 1000) * 19)
    val cached = Integer.valueOf(values.max) eq Integer.valueOf(values.max)
    val floor = if (cached) 0.0 else primitiveFloor
    val partials = values.grouped(20).toSeq
    check("collect_list of ints above 127, copied", collectList(IntegerType), floor) {
      update(_, _, values)
    }
    check("collect_list of ints above 127, 500 partials x 20", collectList(IntegerType), floor) {
      mergePartials(_, _, partials)
    }
    check("collect_set of ints above 127, copied", collectSet(IntegerType), floor) {
      update(_, _, values)
    }
    check("collect_set of ints above 127, 500 partials x 20", collectSet(IntegerType), floor) {
      mergePartials(_, _, partials)
    }
  }

  test("SPARK-62487: boxes the JVM caches count 0, at both ends of the cache") {
    // Integer, Short and Long.valueOf return one shared box for each value from -128 to 127,
    // which the baseline counts once. The values cycle through both ends of the cache and 0, so
    // counting a box for each, or for those at one end only, exceeds it. 8192 values fill the
    // list's capacity, which accounting doesn't see: the floor applies to them too. A set holds
    // each value once, as the baseline counts it, so a check takes 1000 sets together.
    val cachedValues = Seq(-128, 0, 127)
    for ((dataType, box) <- Seq[(DataType, Int => Any)](
        (IntegerType, i => i),
        (DateType, i => i),
        (ShortType, i => i.toShort),
        (LongType, i => i.toLong))) {
      val values = (0 until 8192).map(i => box(cachedValues(i % cachedValues.length)))
      check(s"cached $dataType, copied", collectList(dataType), primitiveFloor) {
        update(_, _, values)
      }
      check(s"cached $dataType, 512 partials x 16", collectList(dataType), primitiveFloor) {
        mergePartials(_, _, values.grouped(16).toSeq)
      }
      check(s"cached $dataType, 1000 sets, copied", collectSet(dataType), primitiveFloor,
          buffers = 1000) {
        update(_, _, cachedValues.map(box))
      }
      // The first partial goes into the empty buffer with ++=, the second value by value.
      check(s"cached $dataType, 1000 sets of 2 partials", collectSet(dataType), primitiveFloor,
          buffers = 1000) {
        mergePartials(_, _, Seq(Seq(box(-128), box(0)), Seq(box(0), box(127))))
      }
    }
  }

  test("SPARK-62487: binary values a user-defined function returns count 0, fresh ones too") {
    // A UDF can return one cached object for many rows, so the binary values it returns count
    // 0 even when each row's is new: only the buffer itself (its slots) is counted, which keeps
    // the lower bound. Grouping keys and values merged from partial buffers still count.
    // 8192 values fill the buffer's capacity, whose spare slots accounting doesn't see.
    val agg = CollectList(FreshBytesUdf(BoundReference(0, LongType, nullable = true)))
    val size = new AccountedSize
    agg.startBufferAccounting(size)
    val buffer = update(agg, agg.createAggregationBuffer(), (0 until 8192).map(_.toLong))
    agg.stopBufferAccounting()
    val accounted = size.bytes + JvmLayout.retained(agg.createAggregationBuffer())
    val total = JvmLayout.retained(buffer)
    val slots = total - buffer.map(v => JvmLayout.retained(v.asInstanceOf[AnyRef])).sum
    logInfo(s"fresh binary UDF: accounted $accounted, buffer without values $slots, total $total")
    // At most the buffer without its values, so the arrays count 0; at least most of it.
    assert(accounted <= slots && accounted >= 0.95 * slots)
  }

  test("SPARK-62487: collect_set merges keep the floor with nulls, mixed sizes and cached boxes") {
    def respectNulls: CollectSet =
      CollectSet(BoundReference(0, StringType, nullable = true), ignoreNulls = false)
    // T1: every partial holds a null.
    check("RESPECT NULLS strings, a null per partial, 500 partials x 20", respectNulls,
        stringFloor) {
      mergePartials(_, _, (0 until 500).map(p => null +: strings(p, 19)))
    }
    // T2: collated values own their arrays; one short value per partial.
    check("collated strings, mixed sizes, 200 partials x 20",
        collectSet(StringType("UTF8_LCASE")), stringFloor) {
      mergePartials(_, _, (0 until 200).map(p => UTF8String.fromString(s"$p") +:
        (0 until 19).map(i => UTF8String.fromString(f"$p%04d-$i%03d-" + "x" * 1000))))
    }
    // T3: every partial holds a JVM-cached box.
    check("longs with a cached value, 500 partials x 20", collectSet(LongType), primitiveFloor) {
      mergePartials(_, _, (0 until 500).map(p =>
        (5L: Any) +: (0 until 19).map(i => (1000000L * p + i + 1000L): Any)))
    }
    // Mixed sizes in values that share each partial's array, and a null in some partials.
    check("strings, mixed sizes and nulls, 200 partials x 20",
        CollectSet(BoundReference(0, StringType, nullable = true), ignoreNulls = false),
        stringFloor) {
      mergePartials(_, _, (0 until 200).map(p => (if (p % 2 == 0) Seq(null) else Nil) ++
        Seq(UTF8String.fromString(s"$p")) ++
        (0 until 18).map(i => UTF8String.fromString(f"$p%04d-$i%03d-" + "x" * (i * 100)))))
    }
    // RESPECT NULLS in update: the null's node counts.
    check("RESPECT NULLS longs, copied", CollectSet(BoundReference(0, LongType, nullable = true),
        ignoreNulls = false), primitiveFloor) {
      update(_, _, null +: (0 until 3000).map(_ * 1000000L))
    }
    // Repeated null rows add no node after the first: 90% null rows among distinct longs.
    check("RESPECT NULLS longs, 90% null rows", CollectSet(BoundReference(0, LongType,
        nullable = true), ignoreNulls = false), primitiveFloor) {
      update(_, _, (0 until 30000).map(i => if (i % 10 == 0) i * 1000000L else null))
    }
  }

  // A value of `dataType`, as the aggregate's input or a partial buffer holds it: distinct for
  // each `i`, and not a box the JVM caches where the type allows that.
  private def valueOf(dataType: DataType, i: Int): Any = dataType match {
    case NullType => null
    case BooleanType => i % 2 == 0
    case ByteType => i.toByte
    case ShortType => (1000 + i % 30000).toShort
    case IntegerType | DateType | _: YearMonthIntervalType => 1000 + i * 1000
    case LongType | TimestampType | TimestampNTZType | _: DayTimeIntervalType | _: TimeType =>
      1000000L * (i + 1)
    case FloatType => 1000.5f + i
    case DoubleType => 1000.5 + i
    case d: DecimalType if d.precision <= Decimal.MAX_LONG_DIGITS =>
      Decimal(1000L + i, d.precision, d.scale)
    case d: DecimalType =>
      val unscaled = BigInt(10).pow(d.precision - 1) + i
      Decimal(BigDecimal(unscaled, d.scale), d.precision, d.scale)
    case _: StringType => UTF8String.fromString(f"$i%06d-$pad")
    case BinaryType => f"$i%06d-$pad".getBytes
    case UuidType => UuidUtils.toBytes(new java.util.UUID(0L, i.toLong))
    case CalendarIntervalType => new CalendarInterval(i, i, 1000L * i)
    case _: TimestampNTZNanosType | _: TimestampLTZNanosType =>
      TimestampNanosVal.fromParts(1000000L * (i + 1), (i % 1000).toShort)
    case VariantType => new VariantVal(f"$i%06d-$pad".getBytes, Array.fill[Byte](8)(i.toByte))
    case _: GeometryType | _: GeographyType => BinaryView.fromBytes(f"$i%06d-$pad".getBytes)
    case ArrayType(elementType, _) =>
      new GenericArrayData(Array(valueOf(elementType, 2 * i), valueOf(elementType, 2 * i + 1)))
    case MapType(keyType, valueType, _) => new ArrayBasedMapData(
      new GenericArrayData(Array(valueOf(keyType, i))),
      new GenericArrayData(Array(valueOf(valueType, i))))
    case StructLike(fields) => new GenericInternalRow(fields.indices.map(j =>
      valueOf(fields(j).dataType, fields.length * i + j)).toArray)
    case udt: UserDefinedType[_] => valueOf(udt.sqlType, i)
    case _: FileType => valueOf(FileType.asStruct, i)
  }

  // Input rows as the operator gets them: UnsafeRows, whose getters make each value new.
  private def inputRows(dataType: DataType, n: Int): Seq[InternalRow] = {
    val toUnsafe = UnsafeProjection.create(Array(dataType))
    (0 until n).map(i => toUnsafe(InternalRow(valueOf(dataType, i))).copy())
  }

  // Checks collect_list and, where it takes `dataType`, collect_set of an input column of
  // `dataType`, in update and in merge mode. collect_set's buffers have the floor `setFloor`.
  private def checkEveryMode(
      dataType: DataType,
      floor: Double,
      setFloor: Option[Double] = None,
      n: Int = 2000): Unit = {
    val column = BoundReference(0, dataType, nullable = true)
    val rows = inputRows(dataType, n)
    val partials = rows.grouped(20).map(_.map(_.get(0, dataType))).toSeq
    for (make <- Seq[() => Expression](() => CollectList(column), () => CollectSet(column))) {
      def agg: TypedImperativeAggregate[AnyRef] with BufferSizeAccountedAggregate =
        make().asInstanceOf[TypedImperativeAggregate[AnyRef] with BufferSizeAccountedAggregate]
      if (agg.checkInputDataTypes().isSuccess) {
        val name = s"${agg.prettyName} of $dataType"
        val aggFloor = if (agg.isInstanceOf[CollectSet]) setFloor.getOrElse(floor) else floor
        check(s"$name, copied", agg, aggFloor) { (a, b) =>
          rows.foldLeft(b)((buffer, row) => a.update(buffer, row))
        }
        check(s"$name, ${partials.length} partials x 20", agg, aggFloor) {
          mergePartials(_, _, partials)
        }
      }
    }
  }

  test("SPARK-62487: variant, spatial, wide decimal, interval and nanosecond values count") {
    for (dataType <- Seq(VariantType, GeometryType(4326), GeographyType(4326),
        ArrayType(VariantType), StructType(Seq(StructField("g", GeometryType(4326)),
          StructField("v", VariantType))))) {
      checkEveryMode(dataType, stringFloor)
    }
    for (dataType <- Seq(DecimalType(38, 0), DecimalType(20, 0), CalendarIntervalType,
        TimestampNTZNanosType(), TimestampLTZNanosType())) {
      checkEveryMode(dataType, primitiveFloor)
    }
    // On JDK 17, hashing a BigDecimal with a fraction (scala's BigDecimal.hashCode -> doubleValue
    // -> toString) caches its string in it, about 80 bytes that collect_set's values then keep and
    // the accounting leaves out (0.70-0.72 of the real size). JDK 21's doubleValue doesn't make
    // the string, and the set's values reach the usual floor.
    for (dataType <- Seq(DecimalType(38, 18), DecimalType(19, 2))) {
      checkEveryMode(dataType, primitiveFloor, setFloor = Some(0.65))
    }
    // A wide decimal kept by struct(...), which doesn't copy it.
    val schema = StructType(Seq(StructField("d", DecimalType(38, 0))))
    val struct = CreateNamedStruct(Seq(Literal("d"), BoundReference(0, DecimalType(38, 0),
      nullable = true)))
    assert(!BufferValueSharing.mayShareValues(struct))
    check("collect_list of struct(decimal(38, 0))", CollectList(struct), primitiveFloor) {
      (a, b) => inputRows(schema(0).dataType, 2000).foldLeft(b)((buf, row) => a.update(buf, row))
    }
    // A literal shares one value with every row: it counts 0.
    for (literal <- Seq(Literal.create(Decimal(BigDecimal("1" * 38)), DecimalType(38, 0)),
        Literal(new CalendarInterval(1, 2, 3L)))) {
      assert(BufferValueSharing.mayShareValues(literal))
      check(s"collect_list of $literal", CollectList(literal), floor = 0.0)(update(_, _,
        (0 until 1000).map(_.toLong)))
    }
  }

  test("SPARK-62487: a compact decimal counts its object alone, whatever its precision") {
    // Decimal(BigInteger) and Decimal(Long) make compact decimals of precision 38 and 20, and the
    // BigDecimal toJavaBigDecimal returns for 0 to 10 at scale 0 is a JVM-wide constant: none of
    // them keeps a BigDecimal, so counting one for them would exceed the real size.
    for ((name, value) <- Seq[(String, Int => Decimal)](
        ("precision 38, values 0 to 10", i => Decimal(java.math.BigInteger.valueOf(i % 11))),
        ("precision 20", i => Decimal(1000000L * (i + 1))))) {
      check(s"collect_list of compact decimals, $name", collectList(DecimalType(38, 0)),
          primitiveFloor) {
        update(_, _, (0 until 10000).map(value))
      }
    }
  }

  test("SPARK-62487: collect_set counts the box of each double or float it keeps") {
    // collect_set keeps a double's or float's bits in a new box, even when the input is shared.
    for (literal <- Seq(Literal(1000.5), Literal(1000.5f))) {
      assert(BufferValueSharing.mayShareValues(literal))
      val set = CollectSet(literal)
      val size = new AccountedSize
      set.startBufferAccounting(size)
      val buffers = (0 until 1000).map(_ => update(set, set.createAggregationBuffer(), Seq(0L)))
      set.stopBufferAccounting()
      val empty = JvmLayout.retained(set.createAggregationBuffer())
      val baseline = JvmLayout.retained(buffers.toArray[AnyRef]) -
        JvmLayout.retained(new Array[AnyRef](buffers.length))
      val accounted = size.bytes + 1000 * empty
      assert(accounted <= baseline && accounted >= primitiveFloor * baseline,
        s"$literal: accounted $accounted, baseline $baseline")
    }
  }

  /**
   * Every concrete DataType class, and what accounting decides for its values: `Sized` types
   * reach the floor in every mode; `CountsZero` values count 0 (the config doc lists them); the
   * rest can't be an aggregate's input. A DataType class without a decision fails the test.
   */
  test("SPARK-62487: every data type's values are counted or documented to count 0") {
    sealed trait Decision
    case class Sized(samples: Seq[DataType], floor: Double) extends Decision
    // The JVM shares their boxes (booleans, bytes) or they are null.
    case class CountsZero(samples: Seq[DataType]) extends Decision
    case object NotAnInput extends Decision
    val decisions = Map[String, Decision](
      "BooleanType" -> CountsZero(Seq(BooleanType)),
      "ByteType" -> CountsZero(Seq(ByteType)),
      "NullType" -> CountsZero(Seq(NullType)),
      "ShortType" -> Sized(Seq(ShortType), primitiveFloor),
      "IntegerType" -> Sized(Seq(IntegerType), primitiveFloor),
      "LongType" -> Sized(Seq(LongType), primitiveFloor),
      "FloatType" -> Sized(Seq(FloatType), primitiveFloor),
      "DoubleType" -> Sized(Seq(DoubleType), primitiveFloor),
      "DecimalType" -> Sized(Seq(DecimalType(10, 2), DecimalType(38, 0)), primitiveFloor),
      // Every user-defined type: its values are those of its sqlType.
      "UserDefinedType" -> Sized(Seq(new ExampleIntRowUDT(3), new TestUDT.MyDenseVectorUDT()),
        primitiveFloor),
      "DateType" -> Sized(Seq(DateType), primitiveFloor),
      "TimestampType" -> Sized(Seq(TimestampType), primitiveFloor),
      "TimestampNTZType" -> Sized(Seq(TimestampNTZType), primitiveFloor),
      "TimestampNTZNanosType" -> Sized(Seq(TimestampNTZNanosType()), primitiveFloor),
      "TimestampLTZNanosType" -> Sized(Seq(TimestampLTZNanosType()), primitiveFloor),
      "TimeType" -> Sized(Seq(TimeType()), primitiveFloor),
      "DayTimeIntervalType" -> Sized(Seq(DayTimeIntervalType()), primitiveFloor),
      "YearMonthIntervalType" -> Sized(Seq(YearMonthIntervalType()), primitiveFloor),
      "CalendarIntervalType" -> Sized(Seq(CalendarIntervalType), primitiveFloor),
      // With its subclasses (internal collation variants).
      "StringType" -> Sized(Seq(StringType, StringType("UTF8_LCASE")), stringFloor),
      "CharType" -> Sized(Seq(CharType(80)), stringFloor),
      "VarcharType" -> Sized(Seq(VarcharType(80)), stringFloor),
      "BinaryType" -> Sized(Seq(BinaryType), stringFloor),
      "UuidType" -> Sized(Seq(UuidType), stringFloor),
      "VariantType" -> Sized(Seq(VariantType), stringFloor),
      "GeometryType" -> Sized(Seq(GeometryType(4326)), stringFloor),
      "GeographyType" -> Sized(Seq(GeographyType(4326)), stringFloor),
      "ArrayType" -> Sized(Seq(ArrayType(StringType), ArrayType(DecimalType(38, 0)),
        ArrayType(ArrayType(LongType))), primitiveFloor),
      "MapType" -> Sized(Seq(MapType(StringType, VariantType),
        MapType(LongType, CalendarIntervalType)), primitiveFloor),
      "StructType" -> Sized(Seq(StructType(Seq(StructField("s", StringType),
        StructField("n", TimestampNTZNanosType()), StructField("d", DecimalType(38, 0))))),
        primitiveFloor),
      "SqlObjectType" -> Sized(Seq(SqlObjectType(Array(StructField("s", StringType),
        StructField("n", TimestampNTZNanosType()), StructField("d", DecimalType(38, 0))))),
        primitiveFloor),
      // A struct of its fields.
      "FileType" -> Sized(Seq(FileType()), stringFloor),
      // VECTOR currently has a schema descriptor but no runtime value representation.
      "VectorDataType" -> NotAnInput,
      // Internal types that no column or expression gives an aggregate.
      "ObjectType" -> NotAnInput)
    val discovered = concreteDataTypeClasses()
    assert(discovered.contains("UserDefinedType") && discovered.contains("StringType") &&
      discovered.contains("DecimalType"), discovered)
    val undecided = discovered -- decisions.keySet
    assert(undecided.isEmpty, s"DataType classes without an accounting decision: $undecided")
    decisions.values.foreach {
      case Sized(samples, floor) => samples.foreach(checkEveryMode(_, floor))
      case CountsZero(samples) => samples.foreach(checkEveryMode(_, floor = 0.0))
      case NotAnInput =>
    }
  }

  // The simple names of the concrete DataType classes in org.apache.spark.sql.types, on every
  // classpath entry that has the package. A user-defined type is named UserDefinedType, and a
  // subclass of StringType other than CharType and VarcharType is named StringType: values of
  // those are of their sqlType, or strings.
  private def concreteDataTypeClasses(): Set[String] = {
    val pkg = "org/apache/spark/sql/types/"
    val loader = classOf[DataType].getClassLoader
    val names = mutable.Set[String]()
    val urls = loader.getResources(pkg)
    while (urls.hasMoreElements) {
      val url = urls.nextElement()
      url.getProtocol match {
        case "jar" =>
          val jar = url.openConnection().asInstanceOf[java.net.JarURLConnection].getJarFile
          jar.entries().asScala.map(_.getName).filter(n => n.startsWith(pkg) &&
            n.endsWith(".class") && !n.substring(pkg.length).contains("/")).foreach(names += _)
        case "file" =>
          new java.io.File(url.toURI).list().filter(_.endsWith(".class"))
            .foreach(n => names += pkg + n)
        case _ =>
      }
    }
    names.toSet.flatMap { (entry: String) =>
      val className = entry.stripSuffix(".class").replace('/', '.')
      Try(Utils.classForName[AnyRef](className, initialize = false)).toOption.filter { c =>
        classOf[DataType].isAssignableFrom(c) && !c.isInterface &&
          !java.lang.reflect.Modifier.isAbstract(c.getModifiers) && !c.isAnonymousClass &&
          !className.contains("$anon")
      }.map { c =>
        if (classOf[UserDefinedType[_]].isAssignableFrom(c)) {
          "UserDefinedType"
        } else if (classOf[StringType].isAssignableFrom(c) && c != classOf[CharType] &&
            c != classOf[VarcharType]) {
          "StringType"
        } else {
          c.getSimpleName.stripSuffix("$")
        }
      }
    }
  }

  test("SPARK-62487: the sizer's layout is the JVM's") {
    val classes = Seq[Class[_]](classOf[UTF8String], classOf[UnsafeRow], classOf[UnsafeArrayData],
      classOf[UnsafeMapData], classOf[Decimal], classOf[GenericInternalRow],
      classOf[GenericArrayData], classOf[ArrayBasedMapData], classOf[java.lang.Long],
      classOf[java.lang.Integer], classOf[java.lang.Short], classOf[java.lang.Double],
      classOf[java.lang.Float], classOf[BigDecimal], classOf[java.math.BigDecimal],
      classOf[java.math.BigInteger], classOf[VariantVal], classOf[BinaryView],
      classOf[CalendarInterval], classOf[TimestampNanosVal]) ++
      Seq("org.apache.spark.sql.catalyst.expressions.aggregate.CollationKeyedElement",
        "scala.collection.mutable.HashSet$Node").flatMap(name =>
        Try(Utils.classForName[AnyRef](name, initialize = false)).toOption)
    for (cls <- classes) {
      // The sizer reads SizeEstimator.shallowSize; JvmLayout is the suite's own walk, and
      // allocatedSize the bytes the JVM allocates for one object.
      val (shell, real) = (SizeEstimator.shallowSize(cls), JvmLayout.shell(cls))
      val allocated = JvmLayout.allocatedSize(cls)
      logInfo(s"${cls.getName}: sizer $shell, JVM $real, allocated $allocated")
      assert(shell == real && real == allocated,
        s"${cls.getName}: sizer $shell, JVM $real, allocated $allocated")
    }
  }

  test("SPARK-62487: values read from the input are counted") {
    val structType = StructType(Seq(StructField("x", LongType), StructField("y", BinaryType)))
    val schema = StructType(Seq(StructField("s", StringType), StructField("l", LongType),
      StructField("b", BinaryType), StructField("d", DecimalType(10, 2)),
      StructField("i", IntegerType), StructField("t", structType)))
    val toUnsafe = UnsafeProjection.create(schema)
    // The aggregate's input rows are UnsafeRows, whose getters make each value new.
    val rows = (0 until 5000).map(i => toUnsafe(InternalRow(UTF8String.fromString(f"$i%06d-$pad"),
      i * 1000000L, f"$i%06d-$pad".getBytes, Decimal(i * 100L + 7, 10, 2), i * 1000,
      InternalRow(i * 1000000L, f"$i%06d-t-$pad".getBytes))).copy())
    def column(i: Int): BoundReference = BoundReference(i, schema(i).dataType, nullable = true)
    def updateRows[T](agg: TypedImperativeAggregate[T], buffer: T): T =
      rows.foldLeft(buffer)((b, row) => agg.update(b, row))
    val struct = CreateNamedStruct(Seq(Literal("s"), column(0), Literal("l"), column(1),
      Literal("b"), column(2), Literal("d"), column(3)))
    for ((name, child, floor, set) <- Seq[(String, Expression, Double, Boolean)](
        ("a long column", column(1), primitiveFloor, true),
        ("a binary column", column(2), stringFloor, true),
        ("a decimal column", column(3), primitiveFloor, true),
        ("struct(s, l, b, d)", struct, stringFloor, true),
        ("object(s, l, b, d)", CreateSqlObject(struct.children), stringFloor, true),
        ("a field of a struct column", GetStructField(column(5), 1), stringFloor, true),
        ("array(l, l)", CreateArray(Seq(column(1), column(1))), primitiveFloor, true),
        ("map(s, d)", CreateMap(Seq(column(0), column(3))), stringFloor, false),
        ("cast(i as bigint)", Cast(column(4), LongType), primitiveFloor, true),
        ("cast(s as binary)", Cast(column(0), BinaryType), stringFloor, true),
        ("cast(d as decimal(12, 2))", Cast(column(3), DecimalType(12, 2)), primitiveFloor,
          true),
        ("cast(t.x as decimal(20, 0))", Cast(GetStructField(column(5), 0), DecimalType(20, 0)),
          primitiveFloor, true))) {
      assert(!BufferValueSharing.mayShareValues(child), name)
      check(s"collect_list of $name", CollectList(child), floor)(updateRows(_, _))
      if (set) check(s"collect_set of $name", CollectSet(child), floor)(updateRows(_, _))
    }
    // Not read from the input, so its binary counts 0 (the optimizer folds a field of struct(...)
    // into the field's own expression anyway).
    assert(BufferValueSharing.mayShareValues(GetStructField(struct, 2)))
  }

  test("SPARK-62487: values that many rows share are counted once at most") {
    val bigBinary = Array.fill[Byte](1024)(7)
    val decimalColumn = BoundReference(0, DecimalType(10, 2), nullable = true)
    // Each child returns one object for many rows or slots: a literal, alone or nested, a UDF,
    // array_repeat, and an expression that is not on the allow-list.
    for ((name, child) <- Seq[(String, Expression)](
        ("a long literal", Literal(1000000L)),
        ("a binary literal", Literal(bigBinary)),
        ("a decimal literal through coalesce",
          Coalesce(Seq(decimalColumn, Literal(Decimal(1234567L, 10, 2))))),
        ("a struct with a long literal", CreateNamedStruct(Seq(Literal("a"),
          BoundReference(0, LongType, nullable = true), Literal("b"), Literal(1000000L)))),
        ("a UDF returning one cached array",
          CachedBytesUdf(BoundReference(0, LongType, nullable = true), bigBinary)),
        // array_repeat puts the column's one box in every slot.
        ("array_repeat of a long column",
          ArrayRepeat(BoundReference(0, LongType, nullable = true), Literal(100))),
        ("a string literal cast to binary", Cast(Literal("x" * 1024), BinaryType)),
        ("an unknown expression returning one cached decimal",
          CachedDecimal(decimalColumn, Decimal(1234567L, 10, 2))))) {
      val input = (0 until 10000).map { i =>
        if (name.contains("decimal")) {
          if (i % 2 == 0) null else Decimal(i * 100L + 7, 10, 2)
        } else {
          i * 1000000L
        }
      }
      check(s"collect_list of $name", CollectList(child), floor = 0.0)(update(_, _, input))
      check(s"collect_set of $name", CollectSet(child), floor = 0.0)(update(_, _, input))
    }
    // array_repeat puts each row's one new array in every slot.
    val binaryColumn = BoundReference(0, BinaryType, nullable = true)
    val arrays = (0 until 2000).map(i => Array.fill[Byte](1024)(i.toByte))
    check("collect_list of array_repeat of a binary column",
      CollectList(ArrayRepeat(binaryColumn, Literal(100))), floor = 0.0)(update(_, _, arrays))
    check("collect_set of array_repeat of a binary column",
      CollectSet(ArrayRepeat(binaryColumn, Literal(100))), floor = 0.0)(update(_, _, arrays))
    // One literal value in the sets of many groups.
    val set = CollectSet(Literal(1000000L))
    val size = new AccountedSize
    set.startBufferAccounting(size)
    val buffers = (0 until 1000).map(_ => update(set, set.createAggregationBuffer(), Seq(0L)))
    set.stopBufferAccounting()
    val empty = JvmLayout.retained(set.createAggregationBuffer())
    val baseline = JvmLayout.retained(buffers.toArray[AnyRef]) -
      JvmLayout.retained(new Array[AnyRef](buffers.length))
    assert(size.bytes + 1000 * empty <= baseline)

    assert(!BufferValueSharing.mayShareValues(BoundReference(0, LongType, nullable = true)))
    // Not read from the input: Add makes a new box for each row, but its boxes count 0 (coverage
    // lost, never an over-count).
    assert(BufferValueSharing.mayShareValues(
      Add(BoundReference(0, LongType, nullable = true), Literal(1L))))
    assert(BufferValueSharing.mayShareValues(CachedDecimal(decimalColumn, Decimal(1L, 10, 2))))
    assert(BufferValueSharing.mayShareValues(Cast(Literal("x"), BinaryType)))
    // A string literal reached through a wrapper and cast to binary: the cast returns the
    // literal's own byte array (UTF8String.getBytes), the same one for every row.
    val structType = StructType(Seq(StructField("f", StringType)))
    val structColumn = BoundReference(0, structType, nullable = true)
    val bigString = Literal("x" * 1024)
    for ((wrapped, child) <- Seq[(String, Expression)](
        ("a not-null string literal cast to binary", Cast(KnownNotNull(bigString), BinaryType)),
        ("a struct literal's field through coalesce cast to binary",
          Cast(GetStructField(Coalesce(Seq(structColumn,
            CreateNamedStruct(Seq(Literal("f"), bigString)))), 0), BinaryType)))) {
      assert(BufferValueSharing.mayShareValues(child), wrapped)
      // The struct column is null in every row, so coalesce returns the literal's struct.
      check(s"collect_list of $wrapped", CollectList(child), floor = 0.0) {
        update(_, _, Seq.fill(2000)(null))
      }
    }
    assert(!BufferValueSharing.mayShareValues(Cast(GetStructField(structColumn, 0), BinaryType)))
    // Only a column or a field of one is cast: a wrapper, even of a column, counts 0.
    assert(BufferValueSharing.mayShareValues(
      Cast(KnownNotNull(BoundReference(0, StringType, nullable = true)), BinaryType)))
    assert(BufferValueSharing.mayShareValues(CreateNamedStruct(Seq(Literal("a"), decimalColumn,
      Literal("b"), CachedDecimal(decimalColumn, Decimal(1L, 10, 2))))))
    assert(!BufferValueSharing.mayShareValues(
      Concat(Seq(BoundReference(0, StringType, nullable = true), Literal("x")))))
    assert(BufferValueSharing.mayShareValues(Literal(1000L)))
    assert(BufferValueSharing.mayShareValues(
      Coalesce(Seq(BoundReference(0, LongType, nullable = true), Literal(1000L)))))
    assert(BufferValueSharing.mayShareValues(
      CachedBytesUdf(BoundReference(0, LongType, nullable = true), bigBinary)))
    assert(BufferValueSharing.mayShareValues(ArrayRepeat(binaryColumn, Literal(100))))
    assert(BufferValueSharing.mayShareValues(
      ArrayRepeat(BoundReference(0, LongType, nullable = true), Literal(100))))
    // Copying the array copies each slot's string.
    assert(!BufferValueSharing.mayShareValues(
      ArrayRepeat(BoundReference(0, StringType, nullable = true), Literal(100))))
    // So does copying an OBJECT, but not for its other attributes.
    assert(!BufferValueSharing.mayShareValues(KnownNotNull(BoundReference(0,
      SqlObjectType(Array(StructField("s", StringType))), nullable = true))))
    assert(BufferValueSharing.mayShareValues(KnownNotNull(BoundReference(0,
      SqlObjectType(Array(StructField("l", LongType))), nullable = true))))
    // A lambda variable returns the value it was set to, for every row it is read in.
    assert(BufferValueSharing.mayShareValues(NamedLambdaVariable("x", LongType, nullable = true)))
  }

  test("SPARK-62803: collect_list with an ordering counts the order values it keeps") {
    def ordered(child: Expression, orderKey: Expression): CollectList =
      CollectList(child, orderExpressions = Seq(SortOrder(orderKey, Ascending)))
    def updateRows(agg: CollectList, buffer: mutable.ArrayBuffer[Any], input: Seq[InternalRow])
        : mutable.ArrayBuffer[Any] = input.foldLeft(buffer)((b, row) => agg.update(b, row))
    def accountedBytes(agg: CollectList, input: Seq[InternalRow]): Long = {
      val size = new AccountedSize
      agg.startBufferAccounting(size)
      updateRows(agg, agg.createAggregationBuffer(), input)
      agg.stopBufferAccounting()
      size.bytes
    }

    val stringColumn = BoundReference(0, StringType, nullable = true)
    val key = BoundReference(1, LongType, nullable = true)
    def stringRows(id: Int, n: Int): Seq[InternalRow] = strings(id, n).zipWithIndex.map {
      case (s, i) => InternalRow(s, (id.toLong * n + i) * 1000000L)
    }
    // Each element is a struct of the collected value and its order value.
    assert(ordered(stringColumn, key).needSaveOrderValue)
    check("strings ordered by a long column", ordered(stringColumn, key), stringFloor) {
      (agg, buffer) => updateRows(agg.asInstanceOf[CollectList], buffer, stringRows(0, 10000))
    }
    // Final and PartialMerge: the values of a deserialized partial are views into its bytes.
    check("strings ordered by a long column, 500 partials x 20", ordered(stringColumn, key),
        stringFloor) { (agg, buffer) =>
      val partialAgg = agg.withNewMutableAggBufferOffset(0).asInstanceOf[CollectList]
      (0 until 500).foldLeft(buffer) { (b, p) =>
        val bytes = partialAgg.serialize(
          updateRows(partialAgg, partialAgg.createAggregationBuffer(), stringRows(p, 20)))
        agg.merge(b, agg.deserialize(bytes.clone()))
      }
    }

    // A collected value read from the input counts; an order value many rows may share counts 0.
    // UnsafeRow getters make each binary value and box new.
    val sharedKeys = Seq[(String, Expression)](
      ("a long column plus one", Add(key, Literal(1L))),
      ("one cached decimal", CachedDecimal(key, Decimal(1234567L, 10, 2))))
    for ((name, sharedKey) <- sharedKeys) {
      assert(BufferValueSharing.mayShareValues(sharedKey), name)
    }
    def unsafeRows(valueType: DataType, value: Int => Any): Seq[InternalRow] = {
      val toUnsafe = UnsafeProjection.create(
        StructType(Seq(StructField("v", valueType), StructField("k", LongType))))
      (0 until 2000).map(i => toUnsafe(InternalRow(value(i), i * 1000000L)).copy())
    }
    val binaryRows = unsafeRows(BinaryType, i => Array.fill[Byte](1024)(i.toByte))
    val longRows = unsafeRows(LongType, i => i * 1000000L)
    val binaryColumn = BoundReference(0, BinaryType, nullable = true)
    val longColumn = BoundReference(0, LongType, nullable = true)
    assert(!BufferValueSharing.mayShareValues(binaryColumn))
    assert(!BufferValueSharing.mayShareValues(longColumn))
    for ((keyName, sharedKey) <- sharedKeys) {
      check(s"binary values ordered by $keyName", ordered(binaryColumn, sharedKey),
          stringFloor) { (agg, buffer) =>
        updateRows(agg.asInstanceOf[CollectList], buffer, binaryRows)
      }
    }
    // The box of each long counts, and the decimal all rows share counts 0.
    check("longs ordered by one cached decimal", ordered(longColumn, sharedKeys(1)._2),
        primitiveFloor) { (agg, buffer) =>
      updateRows(agg.asInstanceOf[CollectList], buffer, longRows)
    }
    // Each order key has its own setting, and with RESPECT NULLS a NULL value keeps a row of its
    // order values. Every other value is NULL.
    val binaryKey = BoundReference(2, BinaryType, nullable = true)
    val keyedRows = {
      val toUnsafe = UnsafeProjection.create(StructType(Seq(StructField("v", LongType),
        StructField("k", LongType), StructField("b", BinaryType))))
      (0 until 10000).map { i =>
        val value = if (i % 2 == 0) null else i * 1000000L
        toUnsafe(InternalRow(value, i * 1000000L, Array.fill[Byte](1024)(i.toByte))).copy()
      }
    }
    check("longs ordered by one cached decimal and a binary column",
        CollectList(longColumn, orderExpressions = Seq(
          SortOrder(sharedKeys(1)._2, Ascending), SortOrder(binaryKey, Ascending))),
        stringFloor) { (agg, buffer) =>
      updateRows(agg.asInstanceOf[CollectList], buffer, keyedRows)
    }
    check("longs with NULLs ordered by a binary column, RESPECT NULLS",
        CollectList(longColumn, ignoreNulls = false,
          orderExpressions = Seq(SortOrder(binaryKey, Ascending))),
        stringFloor) { (agg, buffer) =>
      updateRows(agg.asInstanceOf[CollectList], buffer, keyedRows)
    }

    // Ordered by its own value, the buffer keeps the values alone and counts as without one.
    assert(!ordered(longColumn, longColumn).needSaveOrderValue)
    val unorderedBytes = accountedBytes(CollectList(longColumn), longRows)
    assert(unorderedBytes > 0)
    assert(accountedBytes(ordered(longColumn, longColumn), longRows) == unorderedBytes)
  }

  test("SPARK-62487: the values the sizer treats as uncopied are those copyValue keeps") {
    // Each class a kept value can have: the generic forms as expressions build them, the unsafe
    // forms as an input row's getters return them.
    val types = Seq[DataType](ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType,
      DecimalType(10, 2), DecimalType(38, 0), BinaryType, StringType, VariantType,
      GeometryType(4326), CalendarIntervalType, TimestampNTZNanosType(), ArrayType(LongType),
      MapType(StringType, LongType), StructType(Seq(StructField("a", LongType))))
    val values = types.flatMap(t => Seq(valueOf(t, 1), inputRows(t, 1).head.get(0, t)))
    val classes = values.map(_.getClass).toSet
    for (cls <- Seq[Class[_]](classOf[UTF8String], classOf[BinaryView], classOf[UnsafeRow],
        classOf[GenericInternalRow], classOf[UnsafeArrayData], classOf[GenericArrayData],
        classOf[UnsafeMapData], classOf[ArrayBasedMapData], classOf[Decimal], classOf[VariantVal],
        classOf[CalendarInterval], classOf[TimestampNanosVal], classOf[Array[Byte]])) {
      assert(classes.contains(cls), s"no sample of $cls")
    }
    for (value <- values) {
      val kept = InternalRow.copyValue(value).asInstanceOf[AnyRef] eq value.asInstanceOf[AnyRef]
      assert(BufferElementSizer.isUncopied(value) == kept, value.getClass)
    }
  }

  test("SPARK-62487: a value accounting fails to size counts 0, and the aggregation goes on") {
    // A partial buffer of a long collect_list or collect_set that holds a string: sizing it as a
    // long fails, as a bug in the sizer would.
    val strings = Seq[Any](UTF8String.fromString("not a long"), UTF8String.fromString("nor this"))
    val list = collectList(LongType)
    val set = collectSet(LongType)
    val size = new AccountedSize
    list.startBufferAccounting(size)
    set.startBufferAccounting(size)
    var listBuffer = update(list, list.createAggregationBuffer(), Seq(1000000L, 2000000L))
    var setBuffer = update(set, set.createAggregationBuffer(), Seq(1000000L, 2000000L))
    val bytes = size.bytes
    assert(bytes > 0)

    // collect_list sizes a merged partial in one go, so its long counts 0 too.
    listBuffer = list.merge(listBuffer, mutable.ArrayBuffer[Any](3000000L) ++= strings)
    setBuffer = set.merge(setBuffer, mutable.HashSet[Any]() ++= strings)
    assert(listBuffer == Seq(1000000L, 2000000L, 3000000L) ++ strings)
    assert(setBuffer == Set(1000000L, 2000000L) ++ strings)
    assert(size.bytes == bytes)
    // The later values of the aggregates count 0 too, and are aggregated.
    listBuffer = update(list, listBuffer, Seq(4000000L))
    setBuffer = update(set, setBuffer, Seq(4000000L))
    list.stopBufferAccounting()
    set.stopBufferAccounting()
    assert(size.bytes == bytes)
    assert(listBuffer.last == 4000000L && setBuffer.contains(4000000L))
  }

  test("SPARK-62487: a value an update fails to size counts 0, as do the later ones") {
    // Every Partial and Complete update sizes its value through listAppendedBytes or
    // setAddedBytes. A value they can't size (a string on a long sizer, as a bug in the sizer
    // would make) returns 0 instead of throwing, and so does every later value of the sizer.
    for ((name, sizeOf) <- Seq[(String, (BufferElementSizer, Any) => Long)](
        ("listAppendedBytes", (sizer, value) => sizer.listAppendedBytes(value, 20)),
        ("setAddedBytes", (sizer, value) => sizer.setAddedBytes(value, 20)))) {
      val sizer = new BufferElementSizer(LongType)
      assert(sizeOf(sizer, 1000000L) > 0, name)
      assert(sizeOf(sizer, UTF8String.fromString("not a long")) == 0, name)
      assert(sizeOf(sizer, 2000000L) == 0, name)
    }
  }
}

/** A user-defined function that returns a new 1 KB array for every row. */
case class FreshBytesUdf(child: Expression)
  extends UnaryExpression with UserDefinedExpression with CodegenFallback {
  override def name: String = "fresh_bytes"
  override def dataType: DataType = BinaryType
  override def eval(input: InternalRow): Any = Array.fill[Byte](1024)(7)
  override protected def withNewChildInternal(newChild: Expression): FreshBytesUdf =
    copy(child = newChild)
}

/** A user-defined function that returns one cached array for every row, as a lookup table can. */
case class CachedBytesUdf(child: Expression, bytes: Array[Byte])
  extends UnaryExpression with UserDefinedExpression with CodegenFallback {
  override def name: String = "cached_bytes"
  override def dataType: DataType = BinaryType
  override def eval(input: InternalRow): Any = bytes
  override protected def withNewChildInternal(newChild: Expression): CachedBytesUdf =
    copy(child = newChild)
}

/** An expression that is not on the allow-list and returns one cached decimal for every row. */
case class CachedDecimal(child: Expression, value: Decimal)
  extends UnaryExpression with CodegenFallback {
  override def dataType: DataType = DecimalType(10, 2)
  override def eval(input: InternalRow): Any = value
  override protected def withNewChildInternal(newChild: Expression): CachedDecimal =
    copy(child = newChild)
}
