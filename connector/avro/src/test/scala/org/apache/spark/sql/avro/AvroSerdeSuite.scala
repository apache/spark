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
package org.apache.spark.sql.avro

import org.apache.avro.{Schema, SchemaBuilder}
import org.apache.avro.generic.{GenericRecord, GenericRecordBuilder}

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.catalyst.{InternalRow, NoopFilters}
import org.apache.spark.sql.catalyst.util.RebaseDateTime.RebaseSpec
import org.apache.spark.sql.internal.LegacyBehaviorPolicy.CORRECTED
import org.apache.spark.sql.types.{ArrayType, IntegerType, MapType, SqlObjectType, StringType, StructField, StructType}

/**
 * Tests for [[AvroSerializer]] and [[AvroDeserializer]], complementing those in [[AvroSuite]]
 * with a more specific focus on those classes.
 */
class AvroSerdeSuite extends SparkFunSuite {
  import AvroSerdeSuite._
  import AvroSerdeSuite.MatchType._

  test("OBJECT root and nested nullable rows use Avro RECORD serde") {
    val inner = SqlObjectType(Array(StructField("leaf", IntegerType)))
    val outer = SqlObjectType(Array(StructField("nested", inner)))
    val root = StructType(Seq(StructField("outer", outer)))
    val schema = SchemaConverters.toAvroType(root)
    val outerSchema = schema.getField("outer").schema().getTypes.get(0)
    val innerSchema = outerSchema.getField("nested").schema().getTypes.get(0)
    assert(schema.getType === Schema.Type.RECORD)
    assert(outerSchema.getType === Schema.Type.RECORD)
    assert(innerSchema.getType === Schema.Type.RECORD)

    val rows = Seq(InternalRow(null), InternalRow(InternalRow(null)),
      InternalRow(InternalRow(InternalRow(null))), InternalRow(InternalRow(InternalRow(7))))
    withFieldMatchType { fieldMatch =>
      val serializer = Serializer.create(root, schema, fieldMatch)
      val deserializer = Deserializer.create(root, schema, fieldMatch)
      rows.zipWithIndex.foreach { case (row, index) =>
        val record = serializer.serialize(row).asInstanceOf[GenericRecord]
        val outerRecord = record.get("outer")
        if (index == 0) {
          assert(outerRecord == null)
        } else {
          val nestedRecord = outerRecord.asInstanceOf[GenericRecord].get("nested")
          if (index == 1) {
            assert(nestedRecord == null)
          } else {
            assert(nestedRecord.asInstanceOf[GenericRecord].get("leaf") ===
              (if (index == 2) null else 7))
          }
        }
        val result = deserializer.deserialize(record).get.asInstanceOf[InternalRow]
        if (index == 0) {
          assert(result.isNullAt(0))
        } else {
          val resultOuter = result.getStruct(0, 1)
          if (index == 1) {
            assert(resultOuter.isNullAt(0))
          } else {
            val resultInner = resultOuter.getStruct(0, 1)
            if (index == 2) assert(resultInner.isNullAt(0)) else assert(resultInner.getInt(0) == 7)
          }
        }
      }
      val rootSerializer = new AvroSerializer(outer, outerSchema, false,
        isPositional(fieldMatch), CORRECTED)
      val rootDeserializer = new AvroDeserializer(outerSchema, outer, isPositional(fieldMatch),
        RebaseSpec(CORRECTED), new NoopFilters, false, "", -1, dataSchema = None)
      val record = rootSerializer.serialize(InternalRow(InternalRow(7)))
        .asInstanceOf[GenericRecord]
      assert(record.get("nested").isInstanceOf[GenericRecord])
      assert(rootDeserializer.deserialize(record).get.asInstanceOf[InternalRow]
        .getStruct(0, 1).getInt(0) == 7)
    }
  }

  test("OBJECT in ARRAY and MAP round-trip through Avro serde") {
    val obj = SqlObjectType(Array(StructField("leaf", IntegerType)))
    val root = StructType(Seq(
      StructField("arr", ArrayType(obj)),
      StructField("mp", MapType(StringType, obj))))
    val avroSchema = SchemaConverters.toAvroType(root)
    val row = InternalRow(
      new org.apache.spark.sql.catalyst.util.GenericArrayData(
        Array[Any](InternalRow(1), null)),
      org.apache.spark.sql.catalyst.util.ArrayBasedMapData(
        Array[Any](org.apache.spark.unsafe.types.UTF8String.fromString("k"),
          org.apache.spark.unsafe.types.UTF8String.fromString("n")),
        Array[Any](InternalRow(2), null)))

    withFieldMatchType { fieldMatch =>
      val serializer = Serializer.create(root, avroSchema, fieldMatch)
      val deserializer = Deserializer.create(root, avroSchema, fieldMatch)
      val record = serializer.serialize(row).asInstanceOf[GenericRecord]
      val result = deserializer.deserialize(record).get.asInstanceOf[InternalRow]

      val arr = result.getArray(0)
      assert(arr.numElements() === 2)
      assert(arr.getStruct(0, 1).getInt(0) === 1)
      assert(arr.isNullAt(1))

      val mp = result.getMap(1)
      assert(mp.numElements() === 2)
      val entries = (0 until mp.numElements()).map { i =>
        val k = mp.keyArray().getUTF8String(i).toString
        val v = if (mp.valueArray().isNullAt(i)) None
          else Some(mp.valueArray().getStruct(i, 1).getInt(0))
        k -> v
      }.toMap
      assert(entries === Map("k" -> Some(2), "n" -> None))
    }
  }

  test("Test basic conversion") {
    withFieldMatchType { fieldMatch =>
      val (top, nest) = fieldMatch match {
        case BY_NAME => ("foo", "bar")
        case BY_POSITION => ("NOTfoo", "NOTbar")
      }
      val avro = createNestedAvroSchemaWithFields(top, _.optionalInt(nest))
      val record = new GenericRecordBuilder(avro)
          .set(top, new GenericRecordBuilder(avro.getField(top).schema()).set(nest, 42).build())
          .build()
      val serializer = Serializer.create(CATALYST_STRUCT, avro, fieldMatch)
      val deserializer = Deserializer.create(CATALYST_STRUCT, avro, fieldMatch)
      assert(serializer.serialize(deserializer.deserialize(record).get) === record)
    }
  }

  test("Fail to convert with field type mismatch") {
    val avro = createAvroSchemaWithTopLevelFields(_.requiredInt("foo"))
    withFieldMatchType { fieldMatch =>
      assertFailedConversionMessage(avro, Deserializer, fieldMatch,
        "Cannot convert Avro field 'foo' to SQL field 'foo' because schema is incompatible " +
          s"""(avroType = "int", sqlType = ${CATALYST_STRUCT.head.dataType.sql})""")

      assertFailedConversionMessage(avro, Serializer, fieldMatch,
        s"Cannot convert SQL field 'foo' to Avro field 'foo' because schema is incompatible " +
          s"""(sqlType = ${CATALYST_STRUCT.head.dataType.sql}, avroType = "int")""")
    }
  }

  test("Fail to convert with nested field type mismatch") {
    val avro = createNestedAvroSchemaWithFields("foo", _.optionalFloat("bar"))

    withFieldMatchType { fieldMatch =>
      assertFailedConversionMessage(avro, Deserializer, fieldMatch,
        "Cannot convert Avro field 'foo.bar' to SQL field 'foo.bar' because schema is " +
          """incompatible (avroType = "float", sqlType = INT)""")

      assertFailedConversionMessage(avro, Serializer, fieldMatch,
        "Cannot convert SQL field 'foo.bar' to Avro field 'foo.bar' because " +
          """schema is incompatible (sqlType = INT, avroType = "float")""")
    }
  }

  test("Fail to convert with missing nested Avro fields") {
    val avro = createNestedAvroSchemaWithFields("foo", _.optionalInt("NOTbar"))
    val nonnullCatalyst = new StructType()
        .add("foo", new StructType().add("bar", IntegerType, nullable = false))
    // Positional matching will work fine with the name change, so add a new field
    val extraNonnullCatalyst = new StructType().add("foo",
      new StructType().add("bar", IntegerType).add("baz", IntegerType, nullable = false))

    // deserialize should have no issues when 'bar' is nullable but fail when it is nonnull
    Deserializer.create(CATALYST_STRUCT, avro, BY_NAME)
    assertFailedConversionMessage(avro, Deserializer, BY_NAME,
      "Cannot find field 'foo.bar' in Avro schema",
      nonnullCatalyst)
    assertFailedConversionMessage(avro, Deserializer, BY_POSITION,
      "Cannot find field at position 1 of field 'foo' from Avro schema (using positional matching)",
      extraNonnullCatalyst)

    // serialize fails whether or not 'bar' is nullable
    val byNameMsg = "Cannot find field 'foo.bar' in Avro schema"
    assertFailedConversionMessage(avro, Serializer, BY_NAME, byNameMsg)
    assertFailedConversionMessage(avro, Serializer, BY_NAME, byNameMsg, nonnullCatalyst)
    assertFailedConversionMessage(avro, Serializer, BY_POSITION,
      "Cannot find field at position 1 of field 'foo' from Avro schema (using positional matching)",
      extraNonnullCatalyst)
  }

  test("Fail to convert with deeply nested field type mismatch") {
    val avro = SchemaBuilder.builder().record("toptest").fields()
        .name("top").`type`(createNestedAvroSchemaWithFields("foo", _.optionalFloat("bar")))
        .noDefault().endRecord()
    val catalyst = new StructType().add("top", CATALYST_STRUCT)

    withFieldMatchType { fieldMatch =>
      assertFailedConversionMessage(avro, Deserializer, fieldMatch,
        "Cannot convert Avro field 'top.foo.bar' to SQL field 'top.foo.bar' because schema " +
          """is incompatible (avroType = "float", sqlType = INT)""",
        catalyst)

      assertFailedConversionMessage(avro, Serializer, fieldMatch,
        "Cannot convert SQL field 'top.foo.bar' to Avro field 'top.foo.bar' because schema is " +
          """incompatible (sqlType = INT, avroType = "float")""",
        catalyst)
    }
  }

  test("Fail to convert with missing Catalyst fields") {
    val nestedFooField = SchemaBuilder.record("foo").fields().optionalInt("bar").endRecord()
    val avroExtraOptional = createAvroSchemaWithTopLevelFields(
      _.name("foo").`type`(nestedFooField).noDefault().optionalLong("bar"))
    val avroExtraRequired = createAvroSchemaWithTopLevelFields(
      _.name("foo").`type`(nestedFooField).noDefault().requiredLong("bar"))

    // serializing with extra _nullable_ Avro field is okay, but fails if extra field is required
    withFieldMatchType(Serializer.create(CATALYST_STRUCT, avroExtraOptional, _))
    assertFailedConversionMessage(avroExtraRequired, Serializer, BY_NAME,
      "Found field 'bar' in Avro schema but there is no match in the SQL schema")
    assertFailedConversionMessage(avroExtraRequired, Serializer, BY_POSITION,
      "Found field 'bar' at position 1 of top-level record from Avro schema but there is no " +
        "match in the SQL schema at top-level record (using positional matching)")

    // deserializing should work regardless of whether the extra field is required or not
    withFieldMatchType(Deserializer.create(CATALYST_STRUCT, avroExtraOptional, _))
    withFieldMatchType(Deserializer.create(CATALYST_STRUCT, avroExtraRequired, _))

    val avroExtraNestedOptional =
      createNestedAvroSchemaWithFields("foo", _.optionalInt("bar").optionalInt("baz"))
    val avroExtraNestedRequired =
      createNestedAvroSchemaWithFields("foo", _.optionalInt("bar").requiredInt("baz"))

    // serializing with extra _nullable_ Avro field is okay, but fails if extra field is required
    withFieldMatchType(Serializer.create(CATALYST_STRUCT, avroExtraNestedOptional, _))
    assertFailedConversionMessage(avroExtraNestedRequired, Serializer, BY_NAME,
      "Found field 'foo.baz' in Avro schema but there is no match in the SQL schema")
    assertFailedConversionMessage(avroExtraNestedRequired, Serializer, BY_POSITION,
      s"Found field 'baz' at position 1 of field 'foo' from Avro schema but there is no match " +
        s"in the SQL schema at field 'foo' (using positional matching)")

    // deserializing should work regardless of whether the extra field is required or not
    withFieldMatchType(Deserializer.create(CATALYST_STRUCT, avroExtraNestedOptional, _))
    withFieldMatchType(Deserializer.create(CATALYST_STRUCT, avroExtraNestedRequired, _))
  }

  /**
   * Attempt to convert `catalystSchema` to `avroSchema` (or vice-versa if `deserialize` is true),
   * assert that it fails, and assert that the _cause_ of the thrown exception has a message
   * matching `expectedCauseMessage`.
   */
  private def assertFailedConversionMessage(avroSchema: Schema,
      serdeFactory: SerdeFactory[_],
      fieldMatchType: MatchType,
      expectedCauseMessage: String,
      catalystSchema: StructType = CATALYST_STRUCT): Unit = {
    val e = intercept[IncompatibleSchemaException] {
      serdeFactory.create(catalystSchema, avroSchema, fieldMatchType)
    }
    val expectMsg = serdeFactory match {
      case Deserializer =>
        s"Cannot convert Avro type $avroSchema to SQL type ${catalystSchema.sql}."
      case Serializer =>
        s"Cannot convert SQL type ${catalystSchema.sql} to Avro type $avroSchema."
    }
    assert(e.getMessage.contains(expectMsg))
    assert(e.getCause.getMessage === expectedCauseMessage)
  }

  def withFieldMatchType(f: MatchType => Unit): Unit = {
    MatchType.values.foreach { fieldMatchType =>
      withClue(s"fieldMatchType == $fieldMatchType") {
        f(fieldMatchType)
      }
    }
  }
}


object AvroSerdeSuite {

  private val CATALYST_STRUCT =
    new StructType().add("foo", new StructType().add("bar", IntegerType))

  /**
   * Specifier for type of field matching to be used for easy creation of tests that do both
   * positional and by-name field matching.
   */
  private object MatchType extends Enumeration {
    type MatchType = Value
    val BY_NAME, BY_POSITION = Value

    def isPositional(fieldMatchType: MatchType): Boolean = fieldMatchType == BY_POSITION
  }

  import MatchType._
  /**
   * Specifier for type of serde to be used for easy creation of tests that do both
   * serialization and deserialization.
   */
  private sealed trait SerdeFactory[T] {
    def create(sqlSchema: StructType, avroSchema: Schema, fieldMatchType: MatchType): T
  }
  private object Serializer extends SerdeFactory[AvroSerializer] {
    override def create(sql: StructType, avro: Schema, matchType: MatchType): AvroSerializer =
      new AvroSerializer(sql, avro, false, isPositional(matchType), CORRECTED)
  }
  private object Deserializer extends SerdeFactory[AvroDeserializer] {
    override def create(sql: StructType, avro: Schema, matchType: MatchType): AvroDeserializer =
      new AvroDeserializer(
        avro,
        sql,
        isPositional(matchType),
        RebaseSpec(CORRECTED),
        new NoopFilters,
        false,
        "",
        -1,
        dataSchema = None)
  }

  /**
   * Convenience method to create a top-level Avro schema with a single nested record
   * (at field name `nestedRecordFieldName`) which has fields as defined by those set
   * on the field assembler using `f`.
   */
  private def createNestedAvroSchemaWithFields(
      nestedRecordFieldName: String,
      f: SchemaBuilder.FieldAssembler[Schema] => SchemaBuilder.FieldAssembler[Schema]): Schema = {
    createAvroSchemaWithTopLevelFields(_.name(nestedRecordFieldName)
        .`type`(f(SchemaBuilder.builder().record("test").fields()).endRecord())
        .noDefault())
  }

  /**
   * Convenience method to create a top-level Avro schema with fields as defined by those set
   * on the field assembler using `f`.
   */
  private def createAvroSchemaWithTopLevelFields(
      f: SchemaBuilder.FieldAssembler[Schema] => SchemaBuilder.FieldAssembler[Schema]): Schema = {
    f(SchemaBuilder.builder().record("top").fields()).endRecord()
  }
}
