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

import java.util.UUID

import scala.beans.BeanProperty
import scala.collection.mutable

import org.apache.spark.{SPARK_DOC_ROOT, SparkFunSuite, SparkRuntimeException, SparkUnsupportedOperationException}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{CatalystTypeConverters, DeserializerBuildHelper, InternalRow, JavaTypeInference, ScalaReflection, SerializerBuildHelper}
import org.apache.spark.sql.catalyst.analysis.{AnsiTypeCoercion, TypeCheckResult, TypeCoercion}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.encoders.{AgnosticEncoders, ExpressionEncoder}
import org.apache.spark.sql.catalyst.expressions.aggregate.{CollectSet, CollectUnion}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.util.{ArrayData, GenericArrayData, ResolveDefaultColumns, TypeUtils, UuidUtils}
import org.apache.spark.sql.errors.DataTypeErrors.{toSQLId, toSQLType}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

case class UuidHolder(id: UUID)

class UuidBean {
  @BeanProperty var id: UUID = _
}

/** A UDT that a program could register for java.util.UUID; it stores the canonical text. */
class UuidAsStringTestUDT extends UserDefinedType[UUID] {
  override def sqlType: DataType = StringType
  override def serialize(obj: UUID): Any = UTF8String.fromString(obj.toString)
  override def deserialize(datum: Any): UUID = UUID.fromString(datum.toString)
  override def userClass: Class[UUID] = classOf[UUID]
}

class UuidValueSuite extends SparkFunSuite with SQLHelper with ExpressionEvalHelper {
  private val values = Seq(
    "00000000-0000-0000-0000-000000000000",
    "ffffffff-ffff-ffff-ffff-ffffffffffff",
    "00112233-4455-6677-8899-aabbccddeeff",
    "7fffffff-ffff-ffff-ffff-ffffffffffff",
    "80000000-0000-0000-0000-000000000000",
    "00000000-0000-0000-7fff-ffffffffffff",
    "00000000-0000-0000-8000-000000000000",
    "00112233-4455-f677-0899-aabbccddeeff").map(UUID.fromString)

  test("UUID filter literals require a native UUID column") {
    import org.apache.spark.sql.catalyst.StructFilters
    import org.apache.spark.sql.sources

    val id = values(2)
    val eq = sources.EqualTo("id", id)
    val filters = Seq(
      eq,
      sources.EqualNullSafe("id", id),
      sources.GreaterThan("id", id),
      sources.In("id", Array[Any](id, values(1))))
    for (enabled <- Seq("false", "true")) {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> enabled) {
        for (dt <- Seq(StringType, BinaryType, new UuidAsStringTestUDT)) {
          val ref = BoundReference(0, dt, nullable = true)
          filters.foreach { filter =>
            assert(StructFilters.filterToExpression(filter, _ => Some(ref)).isEmpty)
          }
        }
        val ref = BoundReference(0, UuidType, nullable = true)
        val converted = StructFilters.filterToExpression(eq, _ => Some(ref))
        if (enabled.toBoolean) {
          assert(converted.contains(EqualTo(ref, Literal(id))))
        } else {
          assert(converted.isEmpty)
        }
        val udt = new StructType().add("id", new UuidAsStringTestUDT).add("n", IntegerType)
        val isNull = sources.IsNull("id")
        val safe = sources.Or(isNull, sources.Not(sources.IsNotNull("n")))
        val mixed = sources.And(sources.IsNotNull("id"), sources.EqualTo("n", 1))
        val unsafe = sources.Or(eq, sources.IsNull("n"))
        val candidates = Array[sources.Filter](eq, sources.Not(eq), isNull, safe, mixed, unsafe)
        assert(StructFilters.pushedFilters(candidates, udt).toSeq == Seq(isNull, safe, mixed))
        if (enabled.toBoolean) {
          val native = new StructType().add("id", UuidType).add("n", IntegerType)
          assert(StructFilters.pushedFilters(candidates, native).toSeq == candidates.toSeq)
        }
      }
    }
  }

  test("UUID parser preserves all bits and returns independent canonical bytes") {
    values.foreach { value =>
      val canonical = value.toString
      val compact = canonical.replace("-", "").toUpperCase(java.util.Locale.ROOT)
      Seq(canonical, compact).foreach { text =>
        val input = UTF8String.fromString(text)
        val bytes = UuidUtils.parse(input)
        assert(bytes.sameElements(UuidUtils.toBytes(value)))
        bytes(0) = (bytes(0) ^ 1).toByte
        assert(UuidUtils.fromBytes(UuidUtils.parse(input)) == value)
      }
    }
  }

  test("UUID parser checks every digit and separator after trimming surrounding whitespace") {
    val canonical = "00112233-4455-6677-8899-aabbccddeeff"
    val compact = canonical.replace("-", "")
    val expected = UuidUtils.toBytes(UUID.fromString(canonical))
    def reject(text: String): Unit = {
      assert(UuidUtils.parse(UTF8String.fromString(text)) == null, text)
    }
    Seq(canonical, compact).foreach { text =>
      text.indices.foreach { i =>
        reject(text.updated(i, if (text(i) == '-') ':' else 'g'))
      }
      reject(text.dropRight(1))
      reject(text + "0")
      assert(UuidUtils.parse(UTF8String.fromString(s" \t$text\n\r")) === expected)
      assert(UuidUtils.parse(UTF8String.fromString("\b" + text + 0x7f.toChar)) === expected)
      reject(text + 0xa0.toChar)
      reject(text.updated(5, ' '))
    }
    reject(" \t\n")
    reject("0011223-34455-6677-8899-aabbccddeeff")
    reject("00112233--455-6677-8899-aabbccddeeff")
    reject("1-1-1-1-1")
    // A fullwidth zero occupies three bytes, so the input still passes the byte length check.
    reject(Character.toString(0xff10) + compact.drop(3))
    val invalid = UTF8String.fromString(compact).getBytes
    invalid(0) = 0xff.toByte
    assert(UuidUtils.parse(UTF8String.fromBytes(invalid)) == null)
    assert(UuidUtils.parse(null) == null)
  }

  test("UUID JVM encoder inference and round trip") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      assert(ScalaReflection.encoderFor[UUID].dataType == UuidType)
      assert(JavaTypeInference.encoderFor(classOf[UUID]).dataType == UuidType)
      val encoder = ExpressionEncoder[UUID]().resolveAndBind()
      val serialize = encoder.createSerializer()
      val deserialize = encoder.createDeserializer()
      val value = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
      val row = serialize(value).copy()
      assert(row.getBinary(0).toSeq ==
        Seq[Byte](0, 17, 34, 51, 68, 85, 102, 119, -120, -103, -86, -69, -52, -35, -18, -1))
      assert(deserialize(row) == value)
      values.foreach(v => assert(deserialize(serialize(v)) == v))
      assert(deserialize(serialize(null)) == null)
    }
  }

  test("all UUID bits survive converters, literals, and generated evaluation") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val toCatalyst = CatalystTypeConverters.createToCatalystConverter(UuidType)
      val toScala = CatalystTypeConverters.createToScalaConverter(UuidType)
      values.foreach { value =>
        val literal = Literal(value)
        assert(literal.dataType == UuidType)
        assert(toScala(toCatalyst(value)) == value)
        assert(toScala(Literal.create(value, UuidType).value) == value)
        val bytes = UuidUtils.toBytes(value)
        val external = UuidUtils.fromBytes(bytes)
        bytes(0) = (bytes(0) ^ 1).toByte
        assert(external == value)
        assert(UuidUtils.toBytes(value).toSeq == literal.value.asInstanceOf[Array[Byte]].toSeq)
        assert(literal.toString == value.toString)
        assert(literal.sql == s"UUID '$value'")
        checkEvaluation(literal, UuidUtils.toBytes(value))
        checkEvaluation(Cast(literal, StringType), value.toString)
      }
      assert(toCatalyst(null) == null)
      assert(toCatalyst(None) == null)
      assert(toScala(null) == null)
      checkEvaluation(Literal.default(UuidType), new Array[Byte](16))
      intercept[IllegalArgumentException] { Literal(new Array[Byte](15), UuidType) }
      intercept[IllegalArgumentException] { UuidUtils.fromBytes(new Array[Byte](17)) }
    }
  }

  test("UUID row projections use BINARY copy semantics") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val input = UuidUtils.toBytes(values(2))
      val expected = input.clone()
      val reference = BoundReference(0, UuidType, nullable = true)
      val row = InternalRow(input)
      val unsafe = UnsafeProjection.create(Seq(reference))(row).copy()
      val unsafeInterpreted =
        InterpretedUnsafeProjection.createProjection(Seq(reference))(row).copy()
      Seq(
        SafeProjection.create(Seq(reference))(row),
        new InterpretedSafeProjection(Seq(reference))(row)).foreach { projected =>
        assert(projected.getBinary(0).toSeq == expected.toSeq)
      }
      // Unsafe projections copy the bytes into the row buffer.
      input(0) = 99
      Seq(unsafe, unsafeInterpreted).foreach { projected =>
        assert(projected.getBinary(0).toSeq == expected.toSeq)
      }
      // A safe projection over an unsafe row does not alias the row's reused buffer.
      Seq(SafeProjection.create(Seq(reference)), new InterpretedSafeProjection(Seq(reference)))
        .foreach { project =>
          val source = unsafe.copy()
          val safeFromUnsafe = project(source)
          source.pointTo(new Array[Byte](source.getSizeInBytes), source.getSizeInBytes)
          assert(safeFromUnsafe.getBinary(0).toSeq == expected.toSeq)
        }
      checkEvaluation(reference, null, InternalRow(null))
    }
  }

  test("UUID sort prefixes use the first eight canonical bytes") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val input = BoundReference(0, UuidType, nullable = true)
      val prefix = SortPrefix(SortOrder(input, Ascending))
      values.foreach { id =>
        checkEvaluation(prefix, id.getMostSignificantBits, InternalRow(UuidUtils.toBytes(id)))
      }
      checkEvaluation(prefix, null, InternalRow(null))
    }
  }

  test("UUID equality, unsigned ordering, membership and map keys use byte contents") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val value = Literal(values(2))
      val copy = Literal(values(2))
      assert(!TypeUtils.typeWithProperEquals(UuidType))
      checkEvaluation(EqualTo(value, copy), true)
      checkEvaluation(EqualNullSafe(value, copy), true)
      checkEvaluation(In(value, Seq(copy)), true)
      checkEvaluation(InSet(value, Set(copy.value)), true)
      checkEvaluation(InSet(Literal(values(0)), Set(copy.value, null)), null)
      checkEvaluation(InSet(Literal.create(null, UuidType), Set(copy.value)), null)
      Seq((values(0), values(1)), (values(3), values(4)), (values(5), values(6)))
        .foreach { case (low, high) =>
          checkEvaluation(LessThan(Literal(low), Literal(high)), true)
          assert(TypeUtils.getInterpretedOrdering(UuidType)
            .compare(UuidUtils.toBytes(low), UuidUtils.toBytes(high)) < 0)
        }
      val map = CreateMap(Seq(value, Literal(7)))
      checkEvaluation(GetMapValue(map, copy), 7)
      val array = CreateArray(Seq(value, copy))
      checkEvaluation(ArrayContains(array, copy), true)
      checkEvaluation(Size(ArrayDistinct(array)), 1)
    }
  }

  test("UUID SQL hashes use canonical bytes with normal seed chaining and null semantics") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val vectors = Seq(
        (values(0), -300363099, -3510225485978208079L),
        (values(1), -1210324667, -8690740447264083704L),
        (values(2), -2044079851, 3276160142417250311L))
      vectors.foreach { case (value, murmur, xxhash) =>
        checkEvaluation(Murmur3Hash(Seq(Literal(value)), 42), murmur)
        checkEvaluation(XxHash64(Seq(Literal(value)), 42L), xxhash)
      }
      values.foreach { value =>
        val uuid = Literal(value)
        val binary = Literal(UuidUtils.toBytes(value))
        val uuidArgs = Seq(Literal(17), uuid, Literal.create(null, UuidType), uuid)
        val binaryArgs = Seq(Literal(17), binary, Literal.create(null, BinaryType), binary)
        checkEvaluation(Murmur3Hash(Seq(uuid), 42), Murmur3Hash(Seq(binary), 42).eval())
        checkEvaluation(XxHash64(Seq(uuid), 42L), XxHash64(Seq(binary), 42L).eval())
        checkEvaluation(Murmur3Hash(uuidArgs, 42), Murmur3Hash(binaryArgs, 42).eval())
        checkEvaluation(XxHash64(uuidArgs, 42L), XxHash64(binaryArgs, 42L).eval())
      }
      checkEvaluation(Murmur3Hash(Seq(Literal.create(null, UuidType)), 42), 42)
      checkEvaluation(XxHash64(Seq(Literal.create(null, UuidType)), 42L), 42L)
    }
  }

  test("UUID duplicate map keys use content equality") {
    withSQLConf(
      SQLConf.UUID_TYPE_ENABLED.key -> "true",
      SQLConf.MAP_KEY_DEDUP_POLICY.key -> "LAST_WIN") {
      val first = Literal(values(2))
      val same = Literal(new UUID(values(2).getMostSignificantBits,
        values(2).getLeastSignificantBits))
      val map = CreateMap(Seq(first, Literal(1), same, Literal(2)))
      checkEvaluation(Size(map), 1)
      checkEvaluation(GetMapValue(map, first), 2)
    }
  }

  test("UUID collect_set deduplicates contents through buffer serialization") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val aggregate = CollectSet(BoundReference(0, UuidType, nullable = true))
      val buffer = aggregate.createAggregationBuffer()
      aggregate.update(buffer, InternalRow(UuidUtils.toBytes(values(2))))
      aggregate.update(buffer, InternalRow(UuidUtils.toBytes(values(2))))
      aggregate.update(buffer, InternalRow(null))
      val restored = aggregate.deserialize(aggregate.serialize(buffer))
      val result = aggregate.eval(restored).asInstanceOf[ArrayData]
      assert(result.numElements() == 1)
      assert(UuidUtils.fromBytes(result.getBinary(0)) == values(2))
    }
  }

  test("UUID collect_union deduplicates contents through buffer serialization") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val aggregate = CollectUnion(
        BoundReference(0, ArrayType(UuidType), nullable = true))
      val buffer = aggregate.createAggregationBuffer()
      val array = new GenericArrayData(Array[Any](
        UuidUtils.toBytes(values(2)), UuidUtils.toBytes(values(2)), null))
      aggregate.update(buffer, InternalRow(array))
      val restored = aggregate.deserialize(aggregate.serialize(buffer))
      val result = aggregate.eval(restored).asInstanceOf[ArrayData]
      assert(result.numElements() == 1)
      assert(UuidUtils.fromBytes(result.getBinary(0)) == values(2))
    }
  }

  test("disabled UUID preview preserves existing Java bean inference") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      val inferred = JavaTypeInference.encoderFor(classOf[UUID]).dataType
      assert(inferred.isInstanceOf[StructType])
      val fields = inferred.asInstanceOf[StructType].fields
      assert(fields.map(_.name).toSet == Set("leastSignificantBits", "mostSignificantBits"))
      assert(fields.forall(_.dataType == LongType))
    }
  }

  // UDTRegistration keeps one process-wide map with no way to remove an entry, so this helper
  // removes the test's registration through reflection when the body ends. Without it, every
  // later suite in this JVM would infer the test UDT instead of UuidEncoder for java.util.UUID.
  private def withUuidUdtRegistered(body: => Unit): Unit = {
    val userClass = classOf[UUID].getName
    assert(!UDTRegistration.exists(userClass))
    UDTRegistration.register(userClass, classOf[UuidAsStringTestUDT].getName)
    try body finally {
      val udtMap = UDTRegistration.getClass.getDeclaredMethod("udtMap")
      udtMap.setAccessible(true)
      udtMap.invoke(UDTRegistration).asInstanceOf[mutable.Map[String, String]].remove(userClass)
      assert(!UDTRegistration.exists(userClass))
    }
  }

  private def fieldType(dataType: DataType): DataType =
    dataType.asInstanceOf[StructType]("id").dataType

  test("a UDT registered for java.util.UUID takes precedence over the built-in mapping") {
    withUuidUdtRegistered {
      Seq("false", "true").foreach { enabled =>
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> enabled) {
          assert(ScalaReflection.encoderFor[UUID].dataType.isInstanceOf[UuidAsStringTestUDT])
          assert(fieldType(ScalaReflection.encoderFor[UuidHolder].dataType)
            .isInstanceOf[UuidAsStringTestUDT])
          assert(fieldType(JavaTypeInference.encoderFor(classOf[UuidBean]).dataType)
            .isInstanceOf[UuidAsStringTestUDT])
          assert(Literal.create(values(2)).dataType.isInstanceOf[UuidAsStringTestUDT])

          val encoder = ExpressionEncoder[UuidHolder]().resolveAndBind()
          val serialize = encoder.createSerializer()
          val deserialize = encoder.createDeserializer()
          values.foreach { v =>
            val row = serialize(UuidHolder(v))
            assert(row.getUTF8String(0).toString == v.toString)
            assert(deserialize(row) == UuidHolder(v))
          }
          assert(deserialize(serialize(UuidHolder(null))) == UuidHolder(null))
        }
      }
    }
  }

  test("without a registered UDT, UUID inference follows the preview conf") {
    assert(!UDTRegistration.exists(classOf[UUID].getName))
    Seq("false", "true").foreach { enabled =>
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> enabled) {
        val beanField = fieldType(JavaTypeInference.encoderFor(classOf[UuidBean]).dataType)
        if (enabled.toBoolean) {
          assert(ScalaReflection.encoderFor[UUID] == AgnosticEncoders.UuidEncoder)
          assert(fieldType(ScalaReflection.encoderFor[UuidHolder].dataType) == UuidType)
          assert(ScalaReflection.encoderFor[Map[String, UUID]].dataType ==
            MapType(StringType, UuidType))
          assert(beanField == UuidType)
        } else {
          Seq[() => Any](
            () => ScalaReflection.encoderFor[UUID],
            () => ScalaReflection.encoderFor[UuidHolder],
            () => ScalaReflection.encoderFor[Map[String, UUID]]
          ).foreach { infer =>
            checkError(
              exception = intercept[SparkUnsupportedOperationException](infer()),
              condition = "ENCODER_NOT_FOUND",
              parameters = Map("typeName" -> "java.util.UUID", "docroot" -> SPARK_DOC_ROOT))
          }
          assert(beanField.asInstanceOf[StructType].fieldNames.toSet ==
            Set("leastSignificantBits", "mostSignificantBits"))
        }
      }
    }
  }

  test("UUID casts ignore surrounding whitespace in all character columns") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val text = values(2).toString
      val compact = "00112233445566778899AABBCCDDEEFF"
      val bytes = UuidUtils.toBytes(values(2))
      def row(s: String): InternalRow = InternalRow(UTF8String.fromString(s))
      for (source <- Seq(StringType, VarcharType(40), CharType(40))) {
        val ref = BoundReference(0, source, nullable = true)
        val padded = source.isInstanceOf[CharType]
        for (mode <- Seq(EvalMode.ANSI, EvalMode.LEGACY, EvalMode.TRY)) {
          val cast = Cast(ref, UuidType, evalMode = mode)
          assert(cast.resolved)
          checkEvaluation(cast, null, InternalRow(null))
          Seq(text, compact, " " + text, text + "\t", text + "\n", s" $compact ").foreach { s =>
            checkEvaluation(cast, bytes, row(if (padded) s.padTo(40, ' ') else s))
          }
          if (mode == EvalMode.ANSI) {
            val bad = " bad".padTo(40, ' ')
            def checkInvalidInput(eval: => Any): Unit = {
              checkError(
                exception = intercept[SparkRuntimeException](eval),
                condition = "CAST_INVALID_INPUT",
                parameters = Map(
                  "expression" -> s"'$bad'",
                  "sourceType" -> toSQLType(source),
                  "targetType" -> toSQLType(UuidType),
                  "ansiConfig" -> "\"spark.sql.ansi.enabled\""),
                queryContext = Array(ExpectedContext(fragment = "", start = -1, stop = -1)))
            }
            checkInvalidInput(evaluateWithoutCodegen(cast, row(bad)))
            withSQLConf(SQLConf.CODEGEN_FACTORY_MODE.key -> "CODEGEN_ONLY") {
              checkInvalidInput(evaluateWithMutableProjection(cast, row(bad)))
              checkInvalidInput(evaluateWithUnsafeProjection(cast, row(bad)))
            }
          } else {
            val invalid = Seq(" \t\n", text + 0xa0.toChar, s"{$text}", s"urn:uuid:$text",
              text.updated(5, ' '), "not-a-uuid", "")
            invalid.foreach { s =>
              checkEvaluation(cast, null, row(if (padded) s.padTo(40, ' ') else s))
            }
          }
        }
      }
    }
  }

  test("UUID character output preserves all digits or fails the length check") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> "true") {
      val ref = BoundReference(0, UuidType, nullable = true)
      val row = InternalRow(UuidUtils.toBytes(values(2)))
      val text = values(2).toString
      for (mode <- Seq(EvalMode.ANSI, EvalMode.LEGACY, EvalMode.TRY)) {
        def cast(target: DataType): Cast = {
          val c = Cast(ref, target, evalMode = mode)
          c.setTagValue(Cast.USER_SPECIFIED_CAST, ())
          assert(c.resolved)
          c
        }
        checkEvaluation(cast(UuidType), row.getBinary(0), row)
        checkEvaluation(cast(StringType), text, row)
        checkEvaluation(cast(VarcharType(36)), text, row)
        checkEvaluation(cast(CharType(40)), text + "    ", row)
        for (target <- Seq(CharType(35), VarcharType(35))) {
          checkEvaluation(cast(target), null, InternalRow(null))
          if (mode == EvalMode.TRY) {
            checkEvaluation(cast(target), null, row)
          } else {
            checkErrorInExpression[SparkRuntimeException](
              cast(target), row, "EXCEED_LIMIT_LENGTH", Map("limit" -> "35"))
          }
        }
      }
    }
  }

  test("TRY_CAST cannot put a failed UUID conversion into a non-nullable slot") {
    def key(dt: DataType): DataType = MapType(dt, IntegerType)
    def elements(dt: DataType): DataType = ArrayType(dt, containsNull = false)
    assert(!Cast.canTryCast(key(StringType), key(UuidType)))
    assert(!Cast.canTryCast(elements(StringType), elements(UuidType)))
    for (short <- Seq(CharType(35), VarcharType(35))) {
      assert(!Cast.canTryCast(key(UuidType), key(short)))
      assert(!Cast.canTryCast(elements(UuidType), elements(short)))
      assert(!Cast.canTryCast(ArrayType(key(UuidType)), ArrayType(key(short))))
      assert(!Cast.canTryCast(key(elements(UuidType)), key(elements(short))))
      assert(Cast.canCast(key(UuidType), key(short)))
      assert(Cast.canAnsiCast(key(UuidType), key(short)))
      val id = BoundReference(0, UuidType, nullable = false)
      assert(!Cast(id, short, evalMode = EvalMode.LEGACY).nullable)
      assert(!Cast(id, short, evalMode = EvalMode.ANSI).nullable)
      assert(Cast(id, short, evalMode = EvalMode.TRY).nullable)
    }
    assert(Cast.canTryCast(key(UuidType), key(VarcharType(36))))
  }

  test("UUID does not acquire implicit coercions, assignments or unrelated casts") {
    for (ansi <- Seq("true", "false")) {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true", SQLConf.ANSI_ENABLED.key -> ansi) {
        val target = TypeCollection(StringType, BinaryType)
        assert(TypeCoercion.implicitCast(Literal(values.head), target).isEmpty)
        assert(AnsiTypeCoercion.implicitCast(Literal(values.head), target).isEmpty)
        val otherTypes = Seq(StringType, CharType(40), VarcharType(36), BinaryType, IntegerType,
          BooleanType, DateType, TimestampType, DayTimeIntervalType(), VariantType)
        otherTypes.foreach { other =>
          assert(TypeCoercion.findWiderTypeForTwo(UuidType, other).isEmpty)
          assert(AnsiTypeCoercion.findWiderTypeForTwo(UuidType, other).isEmpty)
          assert(TypeCoercion.implicitCast(Literal(values.head), other).isEmpty)
          assert(AnsiTypeCoercion.implicitCast(Literal(values.head), other).isEmpty)
          assert(TypeCoercion.implicitCast(Literal.default(other), UuidType).isEmpty)
          assert(AnsiTypeCoercion.implicitCast(Literal.default(other), UuidType).isEmpty)
          assert(!Cast.canANSIStoreAssign(UuidType, other))
          assert(!Cast.canANSIStoreAssign(other, UuidType))
          assert(!Cast.canUpCast(UuidType, other))
          for ((from, to) <- Seq((other, UuidType), (UuidType, other))) {
            val supported = other.isInstanceOf[StringType] || other == VariantType
            assert(Cast.canCast(from, to) == supported)
            assert(Cast.canAnsiCast(from, to) == supported)
            assert(Cast.canTryCast(from, to) == supported)
          }
        }
        assert(TypeCoercion.findWiderTypeForTwo(UuidType, NullType).contains(UuidType))
        assert(Cast.canCast(NullType, UuidType))
        assert(Cast.canANSIStoreAssign(NullType, UuidType))
        checkEvaluation(Cast(Literal.create(null, NullType), UuidType), null)
      }
    }
  }

  test("UUID conversions require explicit casts even in nested or legacy assignments") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val pairs = Seq(
        (UuidType, StringType),
        (UuidType, VariantType),
        (ArrayType(UuidType), VariantType),
        (ArrayType(UuidType), ArrayType(VariantType)),
        (UuidType, CharType(40)),
        (UuidType, VarcharType(36)),
        (ArrayType(UuidType), ArrayType(StringType)),
        (MapType(StringType, UuidType), MapType(StringType, StringType)),
        (MapType(UuidType, IntegerType), MapType(StringType, IntegerType)),
        (new StructType().add("id", UuidType), new StructType().add("id", StringType)))
      for ((uuid, other) <- pairs; (from, to) <- Seq((uuid, other), (other, uuid))) {
        val input = BoundReference(0, from, nullable = true)
        assert(TypeCoercion.implicitCast(input, to).isEmpty)
        assert(AnsiTypeCoercion.implicitCast(input, to).isEmpty)
        assert(!Cast.canANSIStoreAssign(from, to))
        assert(!Cast.canUpCast(from, to))
        for (mode <- Seq(EvalMode.ANSI, EvalMode.LEGACY)) {
          val assignment = Cast(input, to, evalMode = mode)
          assignment.setTagValue(Cast.BY_TABLE_INSERTION, ())
          assert(assignment.checkInputDataTypes().isFailure, assignment)
        }
      }
      for (source <- Seq(NullType, UuidType)) {
        val assignment = Cast(Literal.create(null, source), UuidType, evalMode = EvalMode.LEGACY)
        assignment.setTagValue(Cast.BY_TABLE_INSERTION, ())
        assert(assignment.resolved)
      }
    }
  }

  test("column defaults cannot implicitly convert UUIDs even when the literal fits") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      for ((input, target) <- Seq(
          (Literal(values.head.toString), UuidType), (Literal(values.head), StringType))) {
        val error = intercept[AnalysisException] {
          ResolveDefaultColumns.coerceDefaultValue(input, target, "CREATE TABLE", "id", input.sql)
        }
        assert(error.getCondition == "INVALID_DEFAULT_VALUE.DATA_TYPE")
      }
    }
  }

  test("legacy loose upcasts do not implicitly parse UUIDs") {
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.LEGACY_LOOSE_UPCAST.key -> "true") {
      val input = Seq(AttributeReference("id", StringType)())
      val error = intercept[AnalysisException] {
        ExpressionEncoder[UUID]().resolveAndBind(input)
      }
      assert(error.getCondition == "CANNOT_UP_CAST_DATATYPE")
    }
  }

  test("text serializers validate UUID positions and the preview at analysis") {
    val tz = Some("UTC")
    val struct = new StructType().add("id", UuidType)
    val nested = new StructType().add("s", struct)
    val array = new StructType().add("ids", ArrayType(UuidType))
    val mapKey = new StructType().add("m", MapType(UuidType, IntegerType))
    val structKey = new StructType().add("m", MapType(struct, IntegerType))
    val wrappedKey = new StructType().add("u",
      new PythonUserDefinedType(MapType(UuidType, IntegerType), "test.Map", ""))
    def unsupportedInput(fn: String, dt: DataType): TypeCheckResult =
      DataTypeMismatch(
        errorSubClass = "UNSUPPORTED_INPUT_TYPE",
        messageParameters = Map("functionName" -> toSQLId(fn), "dataType" -> toSQLType(dt)))
    def cannotConvertToJson(name: String, dt: DataType): TypeCheckResult =
      DataTypeMismatch(
        errorSubClass = "CANNOT_CONVERT_TO_JSON",
        messageParameters = Map("name" -> toSQLId(name), "type" -> toSQLType(dt)))
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      Seq(struct, nested, array, mapKey, structKey, wrappedKey).foreach { dt =>
        val input = Literal.create(null, dt)
        val csv = StructsToCsv(Map.empty, input, tz).checkInputDataTypes()
        val xml = StructsToXml(Map.empty, input, tz).checkInputDataTypes()
        if (dt == mapKey || dt == structKey || dt == wrappedKey) {
          assert(csv == unsupportedInput("to_csv", dt))
          assert(xml == unsupportedInput("to_xml", dt))
        } else {
          assert(csv.isSuccess)
          assert(xml.isSuccess)
        }
        assert(FormatString(Literal("%s"), input).checkInputDataTypes() ==
          unsupportedInput("format_string", dt))
      }
      val attr = new StructType().add("_attr", UuidType)
      val attribute = StructsToXml(Map.empty, Literal.create(null, attr), tz)
      assert(attribute.checkInputDataTypes().isSuccess)
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
        for (dt <- Seq(struct, nested, array, attr)) {
          val input = Literal.create(null, dt)
          assert(StructsToCsv(Map.empty, input, tz).checkInputDataTypes() ==
            unsupportedInput("to_csv", dt))
          assert(StructsToXml(Map.empty, input, tz).checkInputDataTypes() ==
            unsupportedInput("to_xml", dt))
        }
      }
      // A top-level UUID argument of format_string and printf.
      assert(FormatString(Literal("%s"), Literal(values.head)).checkInputDataTypes() ==
        unsupportedInput("format_string", UuidType))
      assert(FormatString(Literal("%s %s"), Literal(1), Literal(values.head))
        .checkInputDataTypes() == unsupportedInput("format_string", UuidType))

      def toJson(dt: DataType): TypeCheckResult =
        StructsToJson(Map.empty, Literal.create(null, dt), tz).checkInputDataTypes()
      Seq(struct, nested, array, ArrayType(UuidType)).foreach { dt =>
        assert(toJson(dt).isSuccess)
      }
      assert(toJson(mapKey) == cannotConvertToJson("m", MapType(UuidType, IntegerType)))
      assert(toJson(structKey) == cannotConvertToJson("m", MapType(struct, IntegerType)))
      assert(toJson(MapType(UuidType, IntegerType)) ==
        cannotConvertToJson("to_json", MapType(UuidType, IntegerType)))
    }
  }

  test("text serializers keep BINARY inputs and UUIDs cast to STRING") {
    val tz = Some("UTC")
    val value = values(2)
    val text = value.toString
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val asString = Cast(Literal(value), StringType)
      val bytes = Literal(Array[Byte](1, 2))
      val binary = CreateNamedStruct(Seq(
        Literal("b"), bytes,
        Literal("m"), CreateMap(Seq(bytes, Literal(1)))))
      Seq[Expression](
        StructsToCsv(Map.empty, CreateNamedStruct(Seq(Literal("b"), bytes)), tz),
        StructsToJson(Map.empty, binary, tz),
        StructsToXml(Map.empty, binary, tz),
        FormatString(Literal("%s"), bytes)).foreach { e =>
        assert(e.checkInputDataTypes().isSuccess, e)
      }
      checkEvaluation(StructsToJson(Map.empty, binary, tz), """{"b":"AQI=","m":{"AQI=":1}}""")

      val cast = CreateNamedStruct(Seq(
        Literal("id"), asString,
        Literal("m"), CreateMap(Seq(asString, Literal(1)))))
      checkEvaluation(
        StructsToCsv(Map.empty, CreateNamedStruct(Seq(Literal("id"), asString)), tz), text)
      checkEvaluation(StructsToJson(Map.empty, cast, tz), s"""{"id":"$text","m":{"$text":1}}""")
      checkEvaluation(
        StructsToXml(Map.empty, CreateNamedStruct(Seq(Literal("_id"), asString)), tz),
        s"""<ROW id="$text"/>""")
      checkEvaluation(FormatString(Literal("%s"), asString), text)
    }
  }

  test("schema-less UUID conversion preserves external values when the preview is off") {
    val value = values(2)
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      assert(CatalystTypeConverters.convertToCatalyst(value).asInstanceOf[UUID] eq value)
      val array = CatalystTypeConverters.convertToCatalyst(Seq(value)).asInstanceOf[ArrayData]
      assert(array.array.head.asInstanceOf[UUID] eq value)
    }
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val bytes = CatalystTypeConverters.convertToCatalyst(value).asInstanceOf[Array[Byte]]
      assert(bytes.sameElements(UuidUtils.toBytes(value)))
    }
  }

  test("UUID JVM boundaries respect the default-off gate") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      Seq[() => Any](
        () => ExpressionEncoder(AgnosticEncoders.UuidEncoder),
        () => SerializerBuildHelper.createSerializer(AgnosticEncoders.UuidEncoder),
        () => DeserializerBuildHelper.createDeserializer(AgnosticEncoders.UuidEncoder),
        () => Cast(Literal("bad"), UuidType).checkInputDataTypes(),
        () => Cast(Literal("bad"), UuidType, evalMode = EvalMode.TRY).checkInputDataTypes(),
        () => Cast(BoundReference(0, UuidType, nullable = true), CharType(36))
          .checkInputDataTypes(),
        () => Literal(values.head),
        () => Literal.create(values.head, UuidType),
        () => CatalystTypeConverters.createToCatalystConverter(UuidType),
        () => CatalystTypeConverters.createToCatalystConverter(ArrayType(UuidType))
      ).foreach { action =>
        checkError(
          exception = intercept[AnalysisException](action()),
          condition = "UNSUPPORTED_UUID_TYPE",
          parameters = Map.empty)
      }
    }
  }

  test("UUID converters check the preview conf when created, not per value") {
    val toCatalyst = withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      CatalystTypeConverters.createToCatalystConverter(UuidType)
    }
    // Like TIME and FILE, a converter built while the type is enabled reads no configuration
    // when it converts a value.
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
      values.foreach { v =>
        assert(toCatalyst(v).asInstanceOf[Array[Byte]].sameElements(UuidUtils.toBytes(v)))
      }
    }
  }
}
