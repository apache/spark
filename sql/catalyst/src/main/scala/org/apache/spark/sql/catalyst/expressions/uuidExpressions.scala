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

package org.apache.spark.sql.catalyst.expressions

import java.nio.ByteBuffer
import java.util.concurrent.ThreadLocalRandom

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.{TypeCheckResult, UnresolvedSeed}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode, FalseLiteral}
import org.apache.spark.sql.catalyst.expressions.codegen.Block._
import org.apache.spark.sql.catalyst.expressions.objects.StaticInvoke
import org.apache.spark.sql.catalyst.types.ops.UuidTypeOps
import org.apache.spark.sql.catalyst.util.{RandomUUIDGenerator, UuidUtils}
import org.apache.spark.sql.types.{AbstractDataType, DataType, ShortType, TimestampType, UuidType}
import org.apache.spark.util.UUIDv7Generator

// Catalyst callers can construct these expressions without going through FunctionRegistry.
private[sql] trait UuidExpression extends Expression {
  abstract override def checkInputDataTypes(): TypeCheckResult = {
    UuidTypeOps.checkEnabled()
    super.checkInputDataTypes()
  }
}

@ExpressionDescription(
  usage = "_FUNC_([seed]) - Returns a random version 4 UUID.",
  arguments = """
    Arguments:
      * seed - An optional INT or BIGINT literal, or NULL. In a batch query, the same seed
        returns the same UUIDs for the same partition and row order, matching the strings that
        uuid(seed) returns. In streaming queries, Spark picks a new seed for each call in
        each micro-batch, as it does for uuid() and rand(). A call inside a subquery Spark runs
        separately, such as an uncorrelated scalar subquery with a FROM clause, keeps its
        analysis-time seed and returns the same UUIDs in every micro-batch. When the seed
        is NULL or omitted, Spark picks a random seed.
  """,
  examples = """
    Examples:
      > SELECT typeof(_FUNC_(42));
       uuid
  """,
  note = """
    This function is non-deterministic. Its values are computed from the seed and are not
    cryptographically unpredictable. Do not use them as secrets or as identifiers that must be
    hard to guess. It requires spark.sql.uuidType.enabled=true.
  """,
  since = "4.5.0",
  group = "misc_funcs")
case class UuidV4(randomSeed: Option[Long] = None)
    extends LeafExpression with Nondeterministic with ExpressionWithRandomSeed
    with UuidExpression {
  def this() = this(None)
  def this(seed: Expression) = this(ExpressionWithRandomSeed.expressionToSeed(seed, "UUIDV4"))

  override def dataType: DataType = UuidType
  override def nullable: Boolean = false
  override def stateful: Boolean = true
  override lazy val resolved: Boolean = randomSeed.isDefined
  override def seedExpression: Expression = randomSeed.map(Literal.apply).getOrElse(UnresolvedSeed)
  override def withNewSeed(seed: Long): UuidV4 = copy(randomSeed = Some(seed))
  override def withShiftedSeed(shift: Long): UuidV4 = copy(randomSeed = randomSeed.map(_ + shift))
  override def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): UuidV4 = copy()

  @transient private var generator: RandomUUIDGenerator = _

  override protected def initializeInternal(partitionIndex: Int): Unit = {
    generator = RandomUUIDGenerator(randomSeed.get + partitionIndex)
  }

  override protected def evalInternal(input: InternalRow): Any =
    UuidUtils.toBytes(generator.getNextUUID())

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val cls = classOf[RandomUUIDGenerator].getName
    val gen = ctx.addMutableState(cls, "uuidGenerator", forceInline = true)
    ctx.addPartitionInitializationStatement(
      s"$gen = new $cls(${randomSeed.get}L + partitionIndex);")
    val utils = UuidUtils.getClass.getName.stripSuffix("$")
    ev.copy(code = code"final byte[] ${ev.value} = $utils.toBytes($gen.getNextUUID());",
      isNull = FalseLiteral)
  }
}

@ExpressionDescription(
  usage = "_FUNC_() - Returns a version 7 UUID containing the current Unix time in milliseconds.",
  examples = """
    Examples:
      > SELECT typeof(_FUNC_());
       uuid
  """,
  note = """
    This function is non-deterministic and does not guarantee monotonic ordering.
    Values can change on retry or recomputation and are not cryptographically unpredictable.
    Do not use them as secrets or as identifiers that must be hard to guess.
    It requires spark.sql.uuidType.enabled=true.
  """,
  since = "4.5.0",
  group = "misc_funcs")
case class UuidV7(randomSeed: Option[Long] = None)
    extends LeafExpression with Nondeterministic with ExpressionWithRandomSeed
    with UuidExpression {
  def this() = this(None)

  // The analyzer assigns a seed to distinguish independent calls for subquery and cache reuse.
  // It is not a SQL argument and does not seed the clock or random bits of the UUID.
  override protected def stringArgs: Iterator[Any] = Iterator.empty
  override lazy val resolved: Boolean = randomSeed.isDefined
  override def seedExpression: Expression = randomSeed.map(Literal.apply).getOrElse(UnresolvedSeed)
  override def withNewSeed(seed: Long): UuidV7 = copy(randomSeed = Some(seed))
  override def withShiftedSeed(shift: Long): UuidV7 = copy(randomSeed = randomSeed.map(_ + shift))

  override def dataType: DataType = UuidType
  override def nullable: Boolean = false
  override protected def initializeInternal(partitionIndex: Int): Unit = ()
  override protected def evalInternal(input: InternalRow): Any = UuidExpressionUtils.nextV7()

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val utils = UuidExpressionUtils.getClass.getName.stripSuffix("$")
    ev.copy(code = code"final byte[] ${ev.value} = $utils.nextV7();", isNull = FalseLiteral)
  }
}

@ExpressionDescription(
  usage = "_FUNC_(value) - Returns the RFC UUID version (1 to 8) as a smallint, or NULL.",
  arguments = """
    Arguments:
      * value - A UUID. Requires spark.sql.uuidType.enabled=true.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(uuidv4(42));
       4
  """,
  since = "4.5.0",
  group = "misc_funcs")
case class UuidExtractVersion(child: Expression)
    extends UnaryExpression with RuntimeReplaceable with ExpectsInputTypes with UuidExpression {
  override def prettyName: String = "uuid_extract_version"
  override def inputTypes: Seq[AbstractDataType] = Seq(UuidType)
  override lazy val replacement: Expression = StaticInvoke(
    UuidExpressionUtils.getClass, ShortType, "version", Seq(child), inputTypes)
  override protected def withNewChildInternal(newChild: Expression): UuidExtractVersion =
    copy(child = newChild)
}

@ExpressionDescription(
  usage = "_FUNC_(value) - Returns the timestamp encoded in an RFC v1, v6 or v7 UUID, or NULL.",
  arguments = """
    Arguments:
      * value - A UUID. Requires spark.sql.uuidType.enabled=true.
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(uuidv7()) IS NOT NULL;
       true
  """,
  note = """
    Version 7 has millisecond precision. Versions 1 and 6 round down to microseconds.
    Timestamps outside the supported range return NULL.
  """,
  since = "4.5.0",
  group = "misc_funcs")
case class UuidExtractTimestamp(child: Expression)
    extends UnaryExpression with RuntimeReplaceable with ExpectsInputTypes with UuidExpression {
  override def prettyName: String = "uuid_extract_timestamp"
  override def inputTypes: Seq[AbstractDataType] = Seq(UuidType)
  override lazy val replacement: Expression = StaticInvoke(
    UuidExpressionUtils.getClass, TimestampType, "timestamp", Seq(child), inputTypes)
  override protected def withNewChildInternal(newChild: Expression): UuidExtractTimestamp =
    copy(child = newChild)
}

private[sql] object UuidExpressionUtils {
  def nextV7(): Array[Byte] = {
    val random = ThreadLocalRandom.current()
    UuidUtils.toBytes(UUIDv7Generator.generate(
      System.currentTimeMillis(), random.nextInt(), random.nextLong()))
  }

  private def rfcVersion(bytes: Array[Byte]): Int =
    if ((bytes(8) & 0xc0) == 0x80) (bytes(6) & 0xff) >>> 4 else 0

  def version(bytes: Array[Byte]): java.lang.Short = {
    val v = rfcVersion(bytes)
    if (v >= 1 && v <= 8) java.lang.Short.valueOf(v.toShort) else null
  }

  // UUID v1 and v6 use 100 ns ticks since 1582-10-15. Floor even before the Unix epoch.
  private def toMicros(ticks: Long): Long = Math.floorDiv(ticks - 122192928000000000L, 10L)

  def timestamp(bytes: Array[Byte]): java.lang.Long = {
    val high = ByteBuffer.wrap(bytes).getLong
    rfcVersion(bytes) match {
      case 1 =>
        toMicros(((high & 0xfffL) << 48) | (((high >>> 16) & 0xffffL) << 32) | (high >>> 32))
      case 6 => toMicros(((high >>> 16) << 12) | (high & 0xfffL))
      case 7 =>
        val millis = high >>> 16
        // The unsigned 48-bit field can represent instants beyond year 9999.
        if (millis <= 253402300799999L) java.lang.Long.valueOf(millis * 1000L) else null
      case _ => null
    }
  }
}
