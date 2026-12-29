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

package org.apache.spark.sql.execution.datasources.parquet.types.ops

import java.util.UUID

import org.apache.parquet.column.ColumnDescriptor
import org.apache.parquet.filter2.predicate.Operators.BinaryColumn
import org.apache.parquet.filter2.predicate.SparkFilterApi.binaryColumn
import org.apache.parquet.io.api.{Binary, RecordConsumer}
import org.apache.parquet.schema.{LogicalTypeAnnotation, Type, Types}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY
import org.apache.parquet.schema.Type.Repetition

import org.apache.spark.sql.catalyst.expressions.SpecializedGetters
import org.apache.spark.sql.catalyst.util.UuidUtils
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.execution.datasources.parquet.{ParentContainerUpdater, ParquetPrimitiveConverter, ParquetVectorUpdater, ParquetVectorUpdaterFactory}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, DataType, UserDefinedType, UuidType}

/** Parquet and Catalyst store the same 16 UUID bytes in network byte order. */
private[parquet] object UuidTypeParquetOps extends ParquetTypeOps {
  private val Length = 16

  override def convertToParquetType(
      fieldName: String, repetition: Repetition, inShredded: Boolean): Type =
    Types.primitive(FIXED_LEN_BYTE_ARRAY, repetition).length(Length)
      .as(LogicalTypeAnnotation.uuidType()).named(fieldName)

  override def makeWriter(
      recordConsumer: () => RecordConsumer,
      makeFieldWriter: DataType => (SpecializedGetters, Int) => Unit
  ): (SpecializedGetters, Int) => Unit = makeFieldWriter(BinaryType)

  // An explicit UUID read schema must not reinterpret arbitrary 16-byte binary values.
  def isUuid(t: Type): Boolean = t.isPrimitive &&
    t.getLogicalTypeAnnotation == LogicalTypeAnnotation.uuidType() &&
    t.asPrimitiveType().getPrimitiveTypeName == FIXED_LEN_BYTE_ARRAY &&
    t.asPrimitiveType().getTypeLength == Length

  override def newConverter(
      parquetType: Type, updater: ParentContainerUpdater): ParquetPrimitiveConverter = {
    if (!isUuid(parquetType)) {
      throw QueryExecutionErrors.cannotCreateParquetConverterForDataTypeError(
        UuidType, parquetType.toString)
    }
    new ParquetPrimitiveConverter(updater)
  }

  override def isBatchReadSupported(sqlConf: SQLConf): Boolean = true

  override def getVectorUpdater(descriptor: ColumnDescriptor): Option[ParquetVectorUpdater] =
    Option.when(isUuid(descriptor.getPrimitiveType)) {
      ParquetVectorUpdaterFactory.fixedLenByteArrayUpdater(Length)
    }

  override def supportsLazyDictionaryDecoding(descriptor: ColumnDescriptor): Boolean =
    isUuid(descriptor.getPrimitiveType)

  private[ops] val filterOps: ParquetFilterOps = new TypedParquetFilterOps[Binary] {
    override val logicalTypeAnnotation: LogicalTypeAnnotation = LogicalTypeAnnotation.uuidType()
    override val primitiveTypeName = FIXED_LEN_BYTE_ARRAY
    override val typeLength: Int = Length
    override val requiresNameMapping: Boolean = true

    override def acceptsValue(value: Any): Boolean = value.isInstanceOf[UUID]
    override def acceptsReadType(readType: DataType): Boolean = readType == UuidType

    // Pruning every row group must not hide an incompatible read schema.
    override def acceptsNullFilter(readType: => Option[DataType]): Boolean =
      readType.exists { dt =>
        val sqlType = UserDefinedType.sqlType(dt)
        sqlType == UuidType || sqlType == BinaryType
      }

    override protected def column(columnPath: Array[String]): BinaryColumn =
      binaryColumn(columnPath)

    // Both Parquet and Catalyst compare these bytes unsigned, unlike UUID.compareTo.
    override protected def toPhysical(value: Any): Binary =
      Binary.fromConstantByteArray(UuidUtils.toBytes(value.asInstanceOf[UUID]))
  }
}
