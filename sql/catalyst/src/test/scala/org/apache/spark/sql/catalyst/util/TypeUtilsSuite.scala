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
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.{DataTypeMismatch, TypeCheckSuccess}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.catalyst.trees.{CurrentOrigin, Origin}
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

  test("failUnsupportedDataType reports the origin for each disabled type") {
    val origin = Origin(line = Some(2), startPosition = Some(2), startIndex = Some(9),
      stopIndex = Some(11), sqlText = Some("SELECT\n  col"))
    val cases = Seq(
      TimeType() -> "UNSUPPORTED_TIME_TYPE",
      TimestampNTZNanosType(9) -> "FEATURE_NOT_ENABLED",
      TimestampLTZNanosType(9) -> "FEATURE_NOT_ENABLED",
      FileType.external -> "UNSUPPORTED_FILE_TYPE",
      GeometryType(4326) -> "UNSUPPORTED_FEATURE.GEOSPATIAL_DISABLED",
      GeographyType(4326) -> "UNSUPPORTED_FEATURE.GEOSPATIAL_DISABLED")
    withSQLConf(
        SQLConf.TIME_TYPE_ENABLED.key -> "false",
        SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "false",
        SQLConf.FILE_TYPE_ENABLED.key -> "false",
        SQLConf.GEOSPATIAL_ENABLED.key -> "false") {
      cases.foreach { case (dataType, condition) =>
        val nested = ArrayType(dataType)
        val explicit = intercept[SparkThrowable] {
          TypeUtils.failUnsupportedDataType(nested, SQLConf.get, origin)
        }
        val ambient = CurrentOrigin.withOrigin(origin) {
          intercept[SparkThrowable] { TypeUtils.failUnsupportedDataType(nested, SQLConf.get) }
        }
        Seq(explicit, ambient).foreach { error =>
          assert(error.getCondition === condition)
          assert(error.getQueryContext.toSeq === Seq(origin.context))
          if (condition == "FEATURE_NOT_ENABLED") {
            assert(error.asInstanceOf[SparkException].getMessage.contains("  col\n  ^^^"))
          } else {
            val analysisError = error.asInstanceOf[AnalysisException]
            assert(analysisError.line === origin.line)
            assert(analysisError.startPosition === origin.startPosition)
          }
        }
      }
    }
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

  test("failUnsupportedDataType retains the condition without JVM stack frames") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      val origin = Origin(stackTrace = Some(Array.empty[StackTraceElement]))
      checkError(intercept[AnalysisException] {
        TypeUtils.failUnsupportedDataType(FileType.external, SQLConf.get, origin)
      }, "UNSUPPORTED_FILE_TYPE", sqlState = Some("0A000"))
    }
  }

  test("failUnsupportedDataType retains the throwing stack when a position is attached") {
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "false") {
      val error = intercept[AnalysisException] {
        TypeUtils.failUnsupportedDataType(TimeType(), SQLConf.get, Origin())
      }
      val origin = Origin(line = Some(1), startPosition = Some(7), startIndex = Some(7),
        stopIndex = Some(10), sqlText = Some("SELECT TIME"))
      val positioned = error.withPosition(origin)
      checkError(positioned, "UNSUPPORTED_TIME_TYPE", sqlState = "0A000",
        context = ExpectedContext("TIME", 7, 10))
      assert(positioned.line == origin.line && positioned.startPosition == origin.startPosition)
      assert(positioned.getStackTrace.toSeq == error.getStackTrace.toSeq)
      assert(positioned.withPosition(Origin()) eq positioned)
    }
  }
}
