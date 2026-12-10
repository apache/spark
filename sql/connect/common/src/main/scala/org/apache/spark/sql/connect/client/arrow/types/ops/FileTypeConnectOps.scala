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

package org.apache.spark.sql.connect.client.arrow.types.ops

import org.apache.arrow.vector.FieldVector

import org.apache.spark.connect.proto
import org.apache.spark.sql.catalyst.encoders.AgnosticEncoder
import org.apache.spark.sql.catalyst.encoders.AgnosticEncoders.{BinaryEncoder, BoxedLongEncoder, FileRefEncoder, StringEncoder}
import org.apache.spark.sql.connect.client.arrow.{ArrowDeserializers, ArrowSerializer, ArrowVectorReader, StructVectors}
import org.apache.spark.sql.connect.common.types.ops.ConnectTypeOps
import org.apache.spark.sql.types.{DataType, FileRef, FileRefInternals, FileType, FileTypeMode}

/**
 * Combined Connect operations for FileType.
 *
 * A FILE is struct-bodied (uri, offset, size, content_type, checksum, inline). The Connect proto
 * carries the FILE type through `proto.DataType.File` and its `FileTypeMode`, while the Arrow
 * payload carries the values as a struct vector tagged as a FILE (see `ArrowUtils.isFileField`).
 * The Arrow serializer and deserializer walk the struct child by child, like the ones of
 * `VariantEncoder` in `ArrowSerializer` and `ArrowDeserializers`, and bind the children by name.
 *
 * Values are the external `FileRef`, including the inline bytes, so that a value survives the
 * round trip through the client unchanged.
 *
 * @param ft
 *   The FileType with its mode
 * @since 4.5.0
 */
private[connect] class FileTypeConnectOps(val ft: FileType) extends ConnectTypeOps {

  override def dataType: DataType = ft

  override def encoder: AgnosticEncoder[_] = FileRefEncoder(ft.mode)

  // ==================== Proto Conversions ====================

  override def toCatalystTypeFromProto(t: proto.DataType): DataType = {
    val mode = t.getFile.getMode match {
      case proto.DataType.FileTypeMode.FILE_TYPE_MODE_EXTERNAL => FileTypeMode.EXTERNAL
      case _ => FileTypeMode.UNKNOWN
    }
    FileType(mode)
  }

  override def toConnectProtoType: proto.DataType = {
    val protoMode = ft.mode match {
      case FileTypeMode.EXTERNAL => proto.DataType.FileTypeMode.FILE_TYPE_MODE_EXTERNAL
      case _ => proto.DataType.FileTypeMode.FILE_TYPE_MODE_UNKNOWN
    }
    proto.DataType
      .newBuilder()
      .setFile(proto.DataType.File.newBuilder().setMode(protoMode).build())
      .build()
  }

  // FILE has no literal syntax: values travel in the Arrow payload, not as literals. A null
  // (or None) is not a FILE value, though, so it stays a typed null literal, as it is for the
  // types without literal support, e.g. when the server sends back an observed metric.
  override def toLiteralProto(
      value: Any,
      builder: proto.Expression.Literal.Builder): proto.Expression.Literal.Builder =
    toLiteral(value, builder)

  override def toLiteralProtoWithType(
      value: Any,
      dt: DataType,
      builder: proto.Expression.Literal.Builder): proto.Expression.Literal.Builder =
    toLiteral(value, builder)

  private def toLiteral(
      value: Any,
      builder: proto.Expression.Literal.Builder): proto.Expression.Literal.Builder =
    value match {
      case null | None => builder.setNull(toConnectProtoType)
      case Some(v) => toLiteral(v, builder)
      case _ => throw FileTypeConnectOps.unsupportedLiteral()
    }

  override def getScalaConverter: proto.Expression.Literal => Any =
    _ => throw FileTypeConnectOps.unsupportedLiteral()

  override def getProtoDataTypeFromLiteral(literal: proto.Expression.Literal): proto.DataType =
    throw FileTypeConnectOps.unsupportedLiteral()

  // ==================== Arrow Serialization ====================

  override def createArrowSerializer(vector: AnyRef): ArrowSerializer.Serializer = vector match {
    case StructVectors(struct, vectors) =>
      def child(name: String): FieldVector = FileTypeConnectOps.childVector(vectors, name)
      new ArrowSerializer.StructSerializer(
        struct,
        Seq(
          new ArrowSerializer.StructFieldSerializer(
            extractor = (v: Any) => v.asInstanceOf[FileRef].uri(),
            ArrowSerializer.serializerFor(StringEncoder, child("uri"))),
          new ArrowSerializer.StructFieldSerializer(
            extractor = (v: Any) => v.asInstanceOf[FileRef].offset(),
            ArrowSerializer.serializerFor(BoxedLongEncoder, child("offset"))),
          new ArrowSerializer.StructFieldSerializer(
            extractor = (v: Any) => v.asInstanceOf[FileRef].size(),
            ArrowSerializer.serializerFor(BoxedLongEncoder, child("size"))),
          new ArrowSerializer.StructFieldSerializer(
            extractor = (v: Any) => v.asInstanceOf[FileRef].contentType(),
            ArrowSerializer.serializerFor(StringEncoder, child("content_type"))),
          new ArrowSerializer.StructFieldSerializer(
            extractor = (v: Any) => v.asInstanceOf[FileRef].checksum(),
            ArrowSerializer.serializerFor(StringEncoder, child("checksum"))),
          new ArrowSerializer.StructFieldSerializer(
            extractor = (v: Any) => FileRefInternals.inline(v.asInstanceOf[FileRef]),
            ArrowSerializer.serializerFor(BinaryEncoder, child("inline")))))
    case other =>
      throw new IllegalArgumentException(
        s"FileTypeConnectOps requires a StructVector or VectorSchemaRoot, " +
          s"got ${other.getClass.getName}")
  }

  override def createArrowDeserializer(
      enc: AgnosticEncoder[_],
      data: AnyRef,
      timeZoneId: String): ArrowDeserializers.Deserializer[Any] = data match {
    case StructVectors(struct, vectors) =>
      def child(name: String, childEncoder: AgnosticEncoder[_]) =
        ArrowDeserializers.deserializerFor(
          childEncoder,
          FileTypeConnectOps.childVector(vectors, name),
          timeZoneId)
      val uriDeser = child("uri", StringEncoder)
      val offsetDeser = child("offset", BoxedLongEncoder)
      val sizeDeser = child("size", BoxedLongEncoder)
      val contentTypeDeser = child("content_type", StringEncoder)
      val checksumDeser = child("checksum", StringEncoder)
      val inlineDeser = child("inline", BinaryEncoder)
      new ArrowDeserializers.StructFieldSerializer[FileRef](struct) {
        override def value(i: Int): FileRef = FileRefInternals.create(
          uriDeser.get(i).asInstanceOf[String],
          offsetDeser.get(i).asInstanceOf[java.lang.Long],
          sizeDeser.get(i).asInstanceOf[java.lang.Long],
          contentTypeDeser.get(i).asInstanceOf[String],
          checksumDeser.get(i).asInstanceOf[String],
          inlineDeser.get(i).asInstanceOf[Array[Byte]])
      }
    case other =>
      throw new IllegalArgumentException(
        s"FileTypeConnectOps requires a StructVector or VectorSchemaRoot, " +
          s"got ${other.getClass.getName}")
  }

  override def createArrowVectorReader(vector: FieldVector): ArrowVectorReader =
    throw new UnsupportedOperationException(
      "FILE values are read through their struct children, not through a vector reader")
}

private object FileTypeConnectOps {

  def unsupportedLiteral(): UnsupportedOperationException =
    new UnsupportedOperationException("literal of type FILE not supported (yet).")

  def childVector(vectors: Seq[FieldVector], name: String): FieldVector =
    vectors
      .find(_.getName == name)
      .getOrElse(throw new IllegalStateException(s"FILE struct is missing the field '$name'"))
}
