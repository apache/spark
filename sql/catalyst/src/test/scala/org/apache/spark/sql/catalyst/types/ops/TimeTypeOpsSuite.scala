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

package org.apache.spark.sql.catalyst.types.ops

import java.time.LocalTime

import scala.reflect.classTag

import org.apache.spark.SparkFunSuite
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.{DeserializerBuildHelper, SerializerBuildHelper}
import org.apache.spark.sql.catalyst.encoders.{Codec, ExpressionEncoder}
import org.apache.spark.sql.catalyst.encoders.AgnosticEncoders.{LocalTimeEncoder, OptionEncoder, TransformingEncoder}
import org.apache.spark.sql.catalyst.plans.SQLHelper
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ObjectType, TimeType}

class TimeTypeOpsSuite extends SparkFunSuite with SQLHelper {

  private val timeEncoder = LocalTimeEncoder(3)

  test("building a TIME serializer is rejected when the TIME type is disabled") {
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "false") {
      checkError(
        exception = intercept[AnalysisException] {
          SerializerBuildHelper.createSerializer(timeEncoder)
        },
        condition = "UNSUPPORTED_TIME_TYPE",
        parameters = Map.empty[String, String])
    }
  }

  test("building a TIME deserializer is rejected when the TIME type is disabled") {
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "false") {
      checkError(
        exception = intercept[AnalysisException] {
          DeserializerBuildHelper.createDeserializer(timeEncoder)
        },
        condition = "UNSUPPORTED_TIME_TYPE",
        parameters = Map.empty[String, String])
    }
  }

  test("building a TIME serializer succeeds when the TIME type is enabled") {
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "true") {
      val serializer = SerializerBuildHelper.createSerializer(timeEncoder)
      assert(serializer.dataType === TimeType(3))
    }
  }

  test("building a TIME deserializer succeeds when the TIME type is enabled") {
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "true") {
      val deserializer = DeserializerBuildHelper.createDeserializer(timeEncoder)
      assert(deserializer.dataType === ObjectType(classOf[LocalTime]))
    }
  }

  test("Option-wrapped TIME values round-trip through the encoder") {
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "true") {
      val encoder = ExpressionEncoder(OptionEncoder(timeEncoder)).resolveAndBind()
      val toRow = encoder.createSerializer()
      val fromRow = encoder.createDeserializer()
      val time = Some(LocalTime.of(12, 13, 14, 123000000))
      assert(fromRow(toRow(time)) === time)
      assert(fromRow(toRow(None)) === None)
    }
  }

  test("a transforming encoder applies its codec around the TIME encoder") {
    withSQLConf(SQLConf.TIME_TYPE_ENABLED.key -> "true") {
      val enc = TransformingEncoder[String, LocalTime](
        classTag[String],
        timeEncoder,
        () => new Codec[String, LocalTime] {
          override def encode(in: String): LocalTime = LocalTime.parse(in)
          override def decode(out: LocalTime): String = out.toString
        })
      val encoder = ExpressionEncoder(enc).resolveAndBind()
      val time = "12:13:14.123"
      val row = encoder.createSerializer()(time)
      assert(encoder.createDeserializer()(row) === time)
    }
  }
}
