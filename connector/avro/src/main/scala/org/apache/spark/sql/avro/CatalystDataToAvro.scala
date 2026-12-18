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

import java.io.ByteArrayOutputStream

import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.io.{BinaryEncoder, EncoderFactory}

import org.apache.spark.sql.catalyst.expressions.{Expression, UnaryExpression}
import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.types.{BinaryType, DataType}

/**
 * Serializes `child` to Avro binary.
 *
 * @param jsonFormatSchema the Avro schema given by the user. Without it, the schema is derived
 *                         from the type of the input.
 * @param analyzedInputType the type and nullability of `child` when `to_avro` was analyzed, which
 *                          a derived schema follows. `to_avro` carries them through the rewrites
 *                          that run before it builds this expression, Python UDF transpilation
 *                          included. The optimizer can narrow the nullability of `child`, for
 *                          example by removing a cast that only makes struct fields nullable,
 *                          and the schema must not change with it. `to_avro` passes none when it
 *                          is given a schema, or when
 *                          spark.sql.legacy.avro.deriveSchemaFromOptimizedInput was true at
 *                          analysis.
 */
case class CatalystDataToAvro(
    child: Expression,
    jsonFormatSchema: Option[String],
    analyzedInputType: Option[(DataType, Boolean)] = None) extends UnaryExpression {

  override def dataType: DataType = BinaryType

  // The type, and its nullability, that the serializer reads and a derived schema follows. The
  // analyzed type is used only when it differs from the type of `child` in nullability alone;
  // the optimizer does not change the values of `child`, so they conform to it.
  @transient private lazy val inputType: (DataType, Boolean) =
    analyzedInputType
      .filter { case (analyzedType, _) =>
        DataTypeUtils.equalsIgnoreNullability(analyzedType, child.dataType)
      }
      .getOrElse((child.dataType, child.nullable))

  @transient private lazy val avroType =
    jsonFormatSchema
      .map(AvroUtils.parseAvroSchema)
      .getOrElse(SchemaConverters.toAvroType(inputType._1, inputType._2))

  @transient private lazy val serializer =
    new AvroSerializer(inputType._1, avroType, inputType._2)

  @transient private lazy val writer =
    new GenericDatumWriter[Any](avroType)

  @transient private var encoder: BinaryEncoder = _

  @transient private lazy val out = new ByteArrayOutputStream

  override def nullSafeEval(input: Any): Any = {
    out.reset()
    encoder = EncoderFactory.get().directBinaryEncoder(out, encoder)
    val avroData = serializer.serialize(input)
    writer.write(avroData, encoder)
    encoder.flush()
    out.toByteArray
  }

  override def prettyName: String = "to_avro"

  // The analyzed input type is not a user argument; keep it out of EXPLAIN output.
  override protected def stringArgs: Iterator[Any] = Iterator(child, jsonFormatSchema)

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val expr = ctx.addReferenceObj("this", this)
    defineCodeGen(ctx, ev, input =>
      s"(byte[]) $expr.nullSafeEval($input)")
  }

  override protected def withNewChildInternal(newChild: Expression): CatalystDataToAvro =
    copy(child = newChild)
}
