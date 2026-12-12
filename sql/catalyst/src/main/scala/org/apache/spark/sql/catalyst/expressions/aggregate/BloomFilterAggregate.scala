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

import java.io.ByteArrayOutputStream

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.Cast.{toSQLExpr, toSQLId, toSQLType, toSQLValue}
import org.apache.spark.sql.catalyst.trees.TernaryLike
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.{RUNTIME_BLOOM_FILTER_MAX_NUM_BITS, RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS}
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.sketch.{BloomFilter, BloomFilterFolding}

/**
 * An internal aggregate function that creates a Bloom filter from input values.
 *
 * @param child                     Child expression of Long values for creating a Bloom filter.
 * @param estimatedNumItemsExpression The number of estimated distinct items (optional).
 * @param numBitsExpression         The number of bits to use (optional).
 * @param capped                    Whether the max numbers of items and bits of runtime bloom
 *                                  filters cap the filter.
 * @param foldToFpp                 The expected false positive probability that the result folds
 *                                  to, see `BloomFilterFolding.foldToFpp`. With it, the filter is
 *                                  of version 3, the only one that folds.
 */
case class BloomFilterAggregate(
    child: Expression,
    estimatedNumItemsExpression: Expression,
    numBitsExpression: Expression,
    override val mutableAggBufferOffset: Int,
    override val inputAggBufferOffset: Int,
    capped: Boolean = true,
    foldToFpp: Option[Double] = None)
  extends TypedImperativeAggregate[BloomFilter] with TernaryLike[Expression] {

  def this(child: Expression, estimatedNumItemsExpression: Expression,
      numBitsExpression: Expression) = {
    this(child, estimatedNumItemsExpression, numBitsExpression, 0, 0)
  }

  def this(child: Expression, estimatedNumItemsExpression: Expression) = {
    this(child, estimatedNumItemsExpression,
      // 1 byte per item.
      Multiply(estimatedNumItemsExpression, Literal(8L)))
  }

  def this(child: Expression, estimatedNumItems: Long) = {
    this(child, Literal(estimatedNumItems),
      Literal(BloomFilter.optimalNumOfBits(estimatedNumItems,
        SQLConf.get.getConf(RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS),
        SQLConf.get.getConf(RUNTIME_BLOOM_FILTER_MAX_NUM_BITS))))
  }

  def this(child: Expression) = {
    this(child, Literal(SQLConf.get.getConf(SQLConf.RUNTIME_BLOOM_FILTER_EXPECTED_NUM_ITEMS)),
      Literal(SQLConf.get.getConf(SQLConf.RUNTIME_BLOOM_FILTER_NUM_BITS)))
  }

  override def checkInputDataTypes(): TypeCheckResult = {
    (first.dataType, second.dataType, third.dataType) match {
      case (_, NullType, _) | (_, _, NullType) =>
        DataTypeMismatch(
          errorSubClass = "UNEXPECTED_NULL",
          messageParameters = Map(
            "exprName" -> "estimatedNumItems or numBits"
          )
        )
      case (LongType | IntegerType | ShortType | ByteType | _: StringType, LongType, LongType) =>
        if (!estimatedNumItemsExpression.foldable) {
          DataTypeMismatch(
            errorSubClass = "NON_FOLDABLE_INPUT",
            messageParameters = Map(
              "inputName" -> toSQLId("estimatedNumItems"),
              "inputType" -> toSQLType(estimatedNumItemsExpression.dataType),
              "inputExpr" -> toSQLExpr(estimatedNumItemsExpression)
            )
          )
        } else if (estimatedNumItemsOpt.isEmpty) {
          DataTypeMismatch(
            errorSubClass = "UNEXPECTED_NULL",
            messageParameters = Map(
              "exprName" -> "estimatedNumItems"
            )
          )
        } else if (estimatedNumItems <= 0L) {
          DataTypeMismatch(
            errorSubClass = "VALUE_OUT_OF_RANGE",
            messageParameters = Map(
              "exprName" -> "estimatedNumItems",
              "valueRange" -> s"(0, ${Long.MaxValue}]",
              "currentValue" -> toSQLValue(estimatedNumItems, LongType)
            )
          )
        } else if (!numBitsExpression.foldable) {
          DataTypeMismatch(
            errorSubClass = "NON_FOLDABLE_INPUT",
            messageParameters = Map(
              "inputName" -> toSQLId("numBitsExpression"),
              "inputType" -> toSQLType(numBitsExpression.dataType),
              "inputExpr" -> toSQLExpr(numBitsExpression)
            )
          )
        } else if (numBitsOpt.isEmpty) {
          DataTypeMismatch(
            errorSubClass = "UNEXPECTED_NULL",
            messageParameters = Map(
              "exprName" -> "numBits"
            )
          )
        } else if (numBits <= 0L) {
          DataTypeMismatch(
            errorSubClass = "VALUE_OUT_OF_RANGE",
            messageParameters = Map(
              "exprName" -> "numBits",
              "valueRange" -> s"(0, ${Long.MaxValue}]",
              "currentValue" -> toSQLValue(numBits, LongType)
            )
          )
        } else {
          require(!capped || estimatedNumItems <=
            SQLConf.get.getConf(RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS))
          require(!capped || numBits <= SQLConf.get.getConf(RUNTIME_BLOOM_FILTER_MAX_NUM_BITS))
          TypeCheckSuccess
        }
      case _ =>
        DataTypeMismatch(
          errorSubClass = "BLOOM_FILTER_WRONG_TYPE",
          messageParameters = Map(
            "functionName" -> toSQLId(prettyName),
            "expectedLeft" -> toSQLType(BinaryType),
            "expectedRight" -> toSQLType(LongType),
            "actual" -> Seq(first.dataType, second.dataType, third.dataType)
              .map(toSQLType).mkString(", ")
          )
        )
    }
  }
  override def nullable: Boolean = true

  override def dataType: DataType = BinaryType

  override def prettyName: String = "bloom_filter_agg"

  // `capped` and `foldToFpp` are not user arguments, so EXPLAIN leaves them out.
  override protected def stringArgs: Iterator[Any] = super.stringArgs.take(5)

  // Mark as lazy so that `estimatedNumItemsOpt` is not evaluated during tree transformation.
  private lazy val estimatedNumItemsOpt: Option[Long] = {
    Option(estimatedNumItemsExpression.eval()).map { v =>
      val n = v.asInstanceOf[Number].longValue
      if (capped) Math.min(n, SQLConf.get.getConf(RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS)) else n
    }
  }

  private lazy val estimatedNumItems: Long = estimatedNumItemsOpt.get

  // Mark as lazy so that `numBitsOpt` is not evaluated during tree transformation.
  private lazy val numBitsOpt: Option[Long] = {
    Option(numBitsExpression.eval()).map { v =>
      val n = v.asInstanceOf[Number].longValue
      if (capped) Math.min(n, SQLConf.get.getConf(RUNTIME_BLOOM_FILTER_MAX_NUM_BITS)) else n
    }
  }

  private lazy val numBits: Long = numBitsOpt.get

  // Mark as lazy so that `updater` is not evaluated during tree transformation.
  private lazy val updater: BloomFilterUpdater = child.dataType match {
    case LongType => LongUpdater
    case IntegerType => IntUpdater
    case ShortType => ShortUpdater
    case ByteType => ByteUpdater
    case _: StringType => BinaryUpdater
  }

  override def first: Expression = child

  override def second: Expression = estimatedNumItemsExpression

  override def third: Expression = numBitsExpression

  override protected def withNewChildrenInternal(
      newChild: Expression,
      newEstimatedNumItemsExpression: Expression,
      newNumBitsExpression: Expression): BloomFilterAggregate = {
    copy(child = newChild, estimatedNumItemsExpression = newEstimatedNumItemsExpression,
      numBitsExpression = newNumBitsExpression)
  }

  // Mark as lazy so that the conf is read where the buffers are created.
  private lazy val version: BloomFilter.Version = if (foldToFpp.isDefined) {
    BloomFilter.Version.V3
  } else {
    BloomFilter.Version.valueOf(
      "V" + SQLConf.get.getConf(SQLConf.LEGACY_BLOOM_FILTER_AGGREGATE_VERSION))
  }

  override def createAggregationBuffer(): BloomFilter = {
    // The seed `BloomFilter.create` uses without one.
    BloomFilter.create(version, estimatedNumItems, numBits, 0)
  }

  override def update(buffer: BloomFilter, inputRow: InternalRow): BloomFilter = {
    val value = child.eval(inputRow)
    // Ignore null values.
    if (value == null) {
      return buffer
    }
    updater.update(buffer, value)
    buffer
  }

  override def merge(buffer: BloomFilter, other: BloomFilter): BloomFilter = {
    buffer.mergeInPlace(other)
  }

  override def eval(buffer: BloomFilter): Any = {
    if (buffer.cardinality() == 0) {
      // There's no set bit in the Bloom filter and hence no not-null value is processed.
      return null
    }
    serialize(foldToFpp.fold(buffer)(BloomFilterFolding.foldToFpp(buffer, _)))
  }

  override def withNewMutableAggBufferOffset(newOffset: Int): BloomFilterAggregate =
    copy(mutableAggBufferOffset = newOffset)

  override def withNewInputAggBufferOffset(newOffset: Int): BloomFilterAggregate =
    copy(inputAggBufferOffset = newOffset)

  override def serialize(obj: BloomFilter): Array[Byte] = {
    BloomFilterAggregate.serialize(obj)
  }

  override def deserialize(bytes: Array[Byte]): BloomFilter = {
    BloomFilterAggregate.deserialize(bytes)
  }
}

object BloomFilterAggregate {
  final def serialize(obj: BloomFilter): Array[Byte] = {
    // V2 and V3 write 4 integers before the words (the version number, the number of hash
    // functions, the seed and the number of words), hence the +16. V1 writes no seed.
    val size = (obj.bitSize() / 8) + 16
    require(size <= Integer.MAX_VALUE, s"actual number of bits is too large $size")
    val out = new ByteArrayOutputStream(size.intValue())
    obj.writeTo(out)
    out.close()
    out.toByteArray
  }

  final def deserialize(bytes: Array[Byte]): BloomFilter = BloomFilter.readFrom(bytes)

  /**
   * A bloom filter aggregate of `child` that expects `numItems` items. With `fpp`, it gets the
   * number of bits those items need for that false positive probability, and 1 at least. When
   * those bits are within the max number of bits, it also gets the number of hash functions of
   * all those items, even over the max number of items. Without `fpp`, it gets `numBits`, or the
   * number of bits that `BloomFilter.optimalNumOfBits` gives those items under the max number of
   * items and bits.
   */
  def sized(
      child: Expression,
      numItems: Long,
      numBits: Option[Long],
      fpp: Option[Double]): BloomFilterAggregate = {
    val fppBits = fpp.map(BloomFilter.optimalNumOfBits(numItems, _).max(1L))
    val capped = !fppBits.exists(_ <= SQLConf.get.getConf(RUNTIME_BLOOM_FILTER_MAX_NUM_BITS))
    fppBits.orElse(numBits).fold(new BloomFilterAggregate(child, numItems)) { bits =>
      new BloomFilterAggregate(child, Literal(numItems), Literal(bits), 0, 0, capped)
    }
  }

  /**
   * A bloom filter aggregate of `child` for at most `numItems` items, whose result folds to `fpp`,
   * see `BloomFilterFolding.foldToFpp`. It gets the bits those items need for `fpp`, as
   * `BloomFilterFolding.foldableNumBits` rounds them within the max number of bits. It gets about
   * the number of hash functions that `fpp` needs, which a fold keeps. When `share`, an even share
   * of the items, overfills those bits for `fpp`, it gets the hash functions of `share` items
   * instead.
   */
  def forFolding(
      child: Expression,
      numItems: Long,
      share: Long,
      fpp: Double): BloomFilterAggregate = {
    // 2^33 bits at most, the largest power of 2 that `serialize` takes.
    val maxNumBits = Math.min(SQLConf.get.getConf(RUNTIME_BLOOM_FILTER_MAX_NUM_BITS), 1L << 33)
    val numBits = BloomFilterFolding.foldableNumBits(
      BloomFilter.optimalNumOfBits(numItems, fpp), maxNumBits)
    val expectedNumItems = BloomFilterFolding.numItemsAtFpp(numBits, fpp).max(share)
    new BloomFilterAggregate(child, Literal(expectedNumItems), Literal(numBits), 0, 0,
      capped = false, foldToFpp = Some(fpp))
  }
}

private trait BloomFilterUpdater {
  def update(bf: BloomFilter, v: Any): Boolean
}

private object LongUpdater extends BloomFilterUpdater with Serializable {
  override def update(bf: BloomFilter, v: Any): Boolean =
    bf.putLong(v.asInstanceOf[Long])
}

private object IntUpdater extends BloomFilterUpdater with Serializable {
  override def update(bf: BloomFilter, v: Any): Boolean =
    bf.putLong(v.asInstanceOf[Int])
}

private object ShortUpdater extends BloomFilterUpdater with Serializable {
  override def update(bf: BloomFilter, v: Any): Boolean =
    bf.putLong(v.asInstanceOf[Short])
}

private object ByteUpdater extends BloomFilterUpdater with Serializable {
  override def update(bf: BloomFilter, v: Any): Boolean =
    bf.putLong(v.asInstanceOf[Byte])
}

private object BinaryUpdater extends BloomFilterUpdater with Serializable {
  override def update(bf: BloomFilter, v: Any): Boolean =
    bf.putBinary(v.asInstanceOf[UTF8String].getBytes)
}
