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

package org.apache.spark.sql.catalyst.util

import org.apache.spark.{SparkException, SparkFunSuite, SparkThrowable}
import org.apache.spark.api.python.PythonEvalType
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, TypeCheckSuccess}
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, PythonUDF}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.errors.DataTypeErrors
import org.apache.spark.sql.internal.{DefaultSqlApiConf, SQLConf}
import org.apache.spark.sql.types._
import org.apache.spark.util.Utils

class TypeUtilsSuite extends SparkFunSuite with SQLHelper {

  private def typeCheckPass(types: Seq[DataType]): Unit = {
    assert(TypeUtils.checkForSameTypeInputExpr(types, "a") == TypeCheckSuccess)
  }

  private def typeCheckFail(types: Seq[DataType]): Unit = {
    assert(TypeUtils.checkForSameTypeInputExpr(types, "a")
      .isInstanceOf[DataTypeMismatch])
  }

  test("checkForSameTypeInputExpr") {
    typeCheckPass(Nil)
    typeCheckPass(StringType :: Nil)
    typeCheckPass(StringType :: StringType :: Nil)

    typeCheckFail(StringType :: IntegerType :: Nil)
    typeCheckFail(StringType :: IntegerType :: Nil)

    // Should also work on arrays. See SPARK-14990
    typeCheckPass(ArrayType(StringType, containsNull = true) ::
      ArrayType(StringType, containsNull = false) :: Nil)
  }

  test("checkForMapKeyType rejects VECTOR in keys and still permits numeric arrays") {
    val vector = VectorDataType(DoubleType, 2)
    withSQLConf(SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      val invalidKeys = Seq(vector, ArrayType(vector), new StructType().add("v", ArrayType(vector)),
        MapType(IntegerType, StringType), ArrayType(VariantType), FileType.external)
      invalidKeys.foreach { keyType =>
        assert(TypeUtils.checkForMapKeyType(keyType) === DataTypeMismatch(
          "INVALID_MAP_KEY_TYPE", Map("keyType" -> DataTypeErrors.toSQLType(keyType))))
      }
      assert(TypeUtils.checkForMapKeyType(ArrayType(DoubleType)) === TypeCheckSuccess)
    }
  }

  test("typeWithProperEquals") {
    // Atomic types have proper equals.
    assert(TypeUtils.typeWithProperEquals(IntegerType))
    assert(TypeUtils.typeWithProperEquals(DoubleType))
    assert(TypeUtils.typeWithProperEquals(BooleanType))
    assert(TypeUtils.typeWithProperEquals(TimestampType))
    // UTF8_BINARY strings support binary equality.
    assert(TypeUtils.typeWithProperEquals(StringType))
    // Non-UTF8_BINARY (collated) strings do not support binary equality.
    assert(!TypeUtils.typeWithProperEquals(StringType("UTF8_LCASE")))
    // Binary type does not have proper equals.
    assert(!TypeUtils.typeWithProperEquals(BinaryType))
    // Complex types are not covered.
    assert(!TypeUtils.typeWithProperEquals(ArrayType(IntegerType)))
    assert(!TypeUtils.typeWithProperEquals(MapType(StringType, IntegerType)))
    assert(!TypeUtils.typeWithProperEquals(new StructType().add("a", IntegerType)))
  }

  test("TIMESTAMP_NANOS_TYPES_ENABLED defaults to Utils.isTesting") {
    assert(SQLConf.get.timestampNanosTypesEnabled === Utils.isTesting)
  }

  test("FILE_TYPE_ENABLED defaults to Utils.isTesting, and is off without a SQLConf") {
    assert(SQLConf.get.isFileTypeEnabled === Utils.isTesting)
    assert(SQLConf.FILE_TYPE_ENABLED.defaultValue === Some(Utils.isTesting))
    assert(!DefaultSqlApiConf.isFileTypeEnabled)
  }

  test("failUnsupportedDataType rejects timestamp nanos types when preview is disabled") {
    val ntzNanos = TimestampNTZNanosType(9)
    val ltzNanos = TimestampLTZNanosType(9)
    val nestedNtzNanos = StructType(StructField("ts", ntzNanos) :: Nil)

    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      val conf = SQLConf.get
      val expectedParams = Map(
        "featureName" -> "Nanosecond-precision timestamp types",
        "configKey" -> "spark.sql.timestampNanosTypes.enabled",
        "configValue" -> "true")
      checkError(
        intercept[SparkException] {
          TypeUtils.failUnsupportedDataType(ntzNanos, conf)
        },
        condition = "FEATURE_NOT_ENABLED",
        parameters = expectedParams)

      checkError(
        intercept[SparkException] {
          TypeUtils.failUnsupportedDataType(ltzNanos, conf)
        },
        condition = "FEATURE_NOT_ENABLED",
        parameters = expectedParams)

      checkError(
        intercept[SparkException] {
          TypeUtils.failUnsupportedDataType(nestedNtzNanos, conf)
        },
        condition = "FEATURE_NOT_ENABLED",
        parameters = expectedParams)
    }
  }

  test("failUnsupportedDataType allows timestamp nanos types when preview is enabled") {
    val ntzNanos = TimestampNTZNanosType(9)
    val ltzNanos = TimestampLTZNanosType(9)
    val nestedLtzNanos = ArrayType(ltzNanos)

    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      TypeUtils.failUnsupportedDataType(ntzNanos, SQLConf.get)
      TypeUtils.failUnsupportedDataType(ltzNanos, SQLConf.get)
      TypeUtils.failUnsupportedDataType(nestedLtzNanos, SQLConf.get)
    }
  }

  test("failUnsupportedDataType does not reject microsecond timestamp types") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      TypeUtils.failUnsupportedDataType(TimestampType, SQLConf.get)
      TypeUtils.failUnsupportedDataType(TimestampNTZType, SQLConf.get)
    }
  }

  test("failUnsupportedDataType rejects the FILE type when it is disabled") {
    val nested = StructType(StructField("f", ArrayType(FileType.external)) :: Nil)
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      Seq(FileType.external, FileType(), nested).foreach { dt =>
        checkError(
          exception = intercept[org.apache.spark.sql.AnalysisException] {
            TypeUtils.failUnsupportedDataType(dt, SQLConf.get)
          },
          condition = "UNSUPPORTED_FILE_TYPE",
          parameters = Map.empty)
      }
    }
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      TypeUtils.failUnsupportedDataType(nested, SQLConf.get)
    }
  }

  test("failIfFileTypeDisabled checks only the FILE type") {
    val nested = StructType(StructField("f", ArrayType(FileType.external)) :: Nil)
    withSQLConf(
        SQLConf.FILE_TYPE_ENABLED.key -> "false",
        SQLConf.VECTOR_TYPE_ENABLED.key -> "false",
        SQLConf.TIME_TYPE_ENABLED.key -> "false",
        SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false") {
      Seq(FileType.external, FileType(), nested).foreach { dt =>
        checkError(
          exception = intercept[org.apache.spark.sql.AnalysisException] {
            TypeUtils.failIfFileTypeDisabled(dt, SQLConf.get)
          },
          condition = "UNSUPPORTED_FILE_TYPE",
          parameters = Map.empty)
      }
      TypeUtils.failIfFileTypeDisabled(TimeType(), SQLConf.get)
      TypeUtils.failIfFileTypeDisabled(TimestampNTZNanosType(9), SQLConf.get)
      TypeUtils.failIfFileTypeDisabled(VectorDataType(FloatType, 3), SQLConf.get)
    }
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      TypeUtils.failIfFileTypeDisabled(nested, SQLConf.get)
    }
  }

  test("failUnsupportedDataType reports a disabled FILE before a disabled VECTOR") {
    val vector = VectorDataType(FloatType, 3)
    // Visit VECTOR first to check that FILE still takes precedence when both are disabled.
    val both = new StructType()
      .add("v", MapType(StringType, ArrayType(vector)))
      .add("f", FileType())
    val vectorOnly = new StructType().add("i", IntegerType).add("v", ArrayType(vector))
    def checkVectorDisabled(dt: DataType): Unit = {
      checkError(
        exception = intercept[SparkException] {
          TypeUtils.failUnsupportedDataType(dt, SQLConf.get)
        },
        condition = "FEATURE_NOT_ENABLED",
        sqlState = Some("56038"),
        parameters = Map(
          "featureName" -> "VECTOR data type",
          "configKey" -> SQLConf.VECTOR_TYPE_ENABLED.key,
          "configValue" -> "true"))
    }
    withSQLConf(
        SQLConf.FILE_TYPE_ENABLED.key -> "false",
        SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkError(
        exception = intercept[org.apache.spark.sql.AnalysisException] {
          TypeUtils.failUnsupportedDataType(both, SQLConf.get)
        },
        condition = "UNSUPPORTED_FILE_TYPE",
        parameters = Map.empty)
      checkVectorDisabled(vectorOnly)
      TypeUtils.failUnsupportedDataType(new StructType().add("i", IntegerType), SQLConf.get)
    }
    withSQLConf(
        SQLConf.FILE_TYPE_ENABLED.key -> "true",
        SQLConf.VECTOR_TYPE_ENABLED.key -> "false") {
      checkVectorDisabled(both)
    }
    withSQLConf(
        SQLConf.FILE_TYPE_ENABLED.key -> "false",
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      checkError(
        exception = intercept[org.apache.spark.sql.AnalysisException] {
          TypeUtils.failUnsupportedDataType(both, SQLConf.get)
        },
        condition = "UNSUPPORTED_FILE_TYPE",
        parameters = Map.empty)
      TypeUtils.failUnsupportedDataType(vectorOnly, SQLConf.get)
    }
    withSQLConf(
        SQLConf.FILE_TYPE_ENABLED.key -> "true",
        SQLConf.VECTOR_TYPE_ENABLED.key -> "true") {
      TypeUtils.failUnsupportedDataType(both, SQLConf.get)
    }
  }

  test("SPARK-63230: a concurrent SET cannot turn a FILE or VECTOR error into a UUID error") {
    val checks = Seq[(DataType, SQLConf) => Unit](
      TypeUtils.failIfPythonTypeDisabled, TypeUtils.failUnsupportedDataType)
    for (check <- checks; (dt, expected) <- Seq(
        FileType() -> "UNSUPPORTED_FILE_TYPE",
        VectorDataType(FloatType, 3) -> "FEATURE_NOT_ENABLED")) {
      val conf = new SQLConf {
        private var fileReads = 0
        private var vectorReads = 0
        override def isFileTypeEnabled: Boolean = {
          fileReads += 1
          fileReads > 1
        }
        override def isVectorTypeEnabled: Boolean = {
          vectorReads += 1
          vectorReads > 1
        }
      }
      val error = intercept[SparkThrowable](check(new StructType().add("v", dt), conf))
      assert(error.getCondition === expected)
    }
  }

  test("SPARK-62609: skip VECTOR and UUID settings for ordinary schemas when FILE is disabled") {
    // The default FILE check already walks this schema.
    val conf = new SQLConf {
      override def isVectorTypeEnabled: Boolean = fail("unexpected VECTOR setting lookup")
      override def isUuidTypeEnabled: Boolean = fail("unexpected UUID setting lookup")
    }
    conf.setConf(SQLConf.FILE_TYPE_ENABLED, false)
    val schema = new StructType().add("a", ArrayType(StringType))
    TypeUtils.failUnsupportedDataType(schema, conf)
    TypeUtils.failIfPythonTypeDisabled(schema, conf)
  }

  test("SPARK-62609: Python schema validation checks UUID in UDT storage") {
    val udt = new PythonUserDefinedType(ArrayType(UuidType), "test.UUIDs", "")
    val inner = new PythonUserDefinedType(UuidType, "test.UUID", "")
    val nested = new PythonUserDefinedType(new StructType().add("id", inner), "test.Nested", "")
    Seq(udt, nested).foreach { dt =>
      val schema = new StructType().add("ids", dt)
      val conf = new SQLConf
      conf.setConf(SQLConf.UUID_TYPE_ENABLED, false)
      val err = intercept[SparkThrowable](TypeUtils.failIfPythonTypeDisabled(schema, conf))
      assert(err.getCondition === "UNSUPPORTED_UUID_TYPE")
      conf.setConf(SQLConf.UUID_TYPE_ENABLED, true)
      TypeUtils.failIfPythonTypeDisabled(schema, conf)
    }
  }

  test("SPARK-63468: Python schema validation checks OBJECT") {
    val obj = SqlObjectType(Array(StructField("a", IntegerType), StructField("A", IntegerType)))
    val udt = new PythonUserDefinedType(ArrayType(obj), "test.Objects", "")
    Seq(obj, ArrayType(obj), MapType(StringType, obj), udt).foreach { dt =>
      val schema = new StructType().add("o", dt)
      val conf = new SQLConf
      conf.setConf(SQLConf.OBJECT_TYPE_ENABLED, false)
      val disabled = intercept[SparkThrowable](TypeUtils.failIfPythonTypeDisabled(schema, conf))
      assert(disabled.getCondition === "FEATURE_NOT_ENABLED")
      conf.setConf(SQLConf.OBJECT_TYPE_ENABLED, true)
      conf.setConf(SQLConf.CASE_SENSITIVE, true)
      TypeUtils.failIfPythonTypeDisabled(schema, conf)
      conf.setConf(SQLConf.CASE_SENSITIVE, false)
      val duplicate = intercept[SparkThrowable](TypeUtils.failIfPythonTypeDisabled(schema, conf))
      assert(duplicate.getCondition === "OBJECT_DUPLICATE_ATTRIBUTE")
    }
  }

  test("SPARK-62609: UUID arguments and results force pickle independently of UDT fallback") {
    val storage = new PythonUserDefinedType(ArrayType(UuidType), "test.UUIDs", "")
    val other = new PythonUserDefinedType(StringType, "test.String", "")
    def mode(input: DataType, output: DataType, legacy: Boolean): Int = {
      // Selecting an execution mode only needs the signature, never a Python worker.
      val udf = PythonUDF("f", null, output, Seq(AttributeReference("i", input)()),
        PythonEvalType.SQL_ARROW_BATCHED_UDF, udfDeterministic = true)
      PythonUDF.correctEvalType(udf, legacy)
    }
    for (legacy <- Seq(true, false)) {
      for (input <- Seq(UuidType, ArrayType(UuidType), storage)) {
        assert(mode(input, StringType, legacy) == PythonEvalType.SQL_BATCHED_UDF)
      }
      for (output <- Seq(UuidType, new StructType().add("id", UuidType), storage)) {
        assert(mode(StringType, output, legacy) == PythonEvalType.SQL_BATCHED_UDF)
      }
      assert(mode(StringType, StringType, legacy) == PythonEvalType.SQL_ARROW_BATCHED_UDF)
    }
    assert(mode(other, StringType, false) == PythonEvalType.SQL_ARROW_BATCHED_UDF)
    assert(mode(other, StringType, true) == PythonEvalType.SQL_BATCHED_UDF)
  }

  test("SPARK-62609: disabled types are reported in FILE, VECTOR, UUID order") {
    // Visit the fields in reverse order of error precedence.
    val schema = new StructType()
      .add("u", MapType(StringType, ArrayType(UuidType)))
      .add("v", VectorDataType(FloatType, 3))
      .add("f", FileType())
    val enabled = Seq(false, true)
    for (file <- enabled; vector <- enabled; uuid <- enabled) {
      withSQLConf(
          SQLConf.FILE_TYPE_ENABLED.key -> file.toString,
          SQLConf.VECTOR_TYPE_ENABLED.key -> vector.toString,
          SQLConf.UUID_TYPE_ENABLED.key -> uuid.toString) {
        if (file && vector && uuid) {
          TypeUtils.failUnsupportedDataType(schema, SQLConf.get)
        } else {
          val error = intercept[SparkThrowable] {
            TypeUtils.failUnsupportedDataType(schema, SQLConf.get)
          }
          val expected =
            if (!file) "UNSUPPORTED_FILE_TYPE"
            else if (!vector) "FEATURE_NOT_ENABLED"
            else "UNSUPPORTED_UUID_TYPE"
          assert(error.getCondition === expected)
        }
      }
    }
  }
}
