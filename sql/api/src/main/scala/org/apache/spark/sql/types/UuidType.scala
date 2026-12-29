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

package org.apache.spark.sql.types

import org.apache.spark.annotation.Unstable

/**
 * The data type representing a 128-bit UUID.
 *
 * The preview supports UUID typed literals and explicit casts between UUID and either character
 * types or VARIANT.
 *
 * The external JVM value is `java.util.UUID`. Internally, all 128 bits are stored as 16
 * big-endian bytes. Enable the preview with `spark.sql.uuidType.enabled` before using UUID values
 * in schemas or queries. Among file formats, only Parquet and JSON support UUID data columns.
 * Spark file tables support UUID directory partitions regardless of file format. Hive SerDe
 * tables do not support UUID partition columns. Use the singleton `DataTypes.UuidType`.
 *
 * @since 4.5.0
 */
@Unstable
class UuidType private () extends AtomicType {

  override def defaultSize: Int = 16

  override def equals(obj: Any): Boolean = obj.isInstanceOf[UuidType]

  override def hashCode(): Int = classOf[UuidType].getSimpleName.hashCode

  private[spark] override def asNullable: UuidType = this
}

/**
 * @since 4.5.0
 */
@Unstable
case object UuidType extends UuidType
