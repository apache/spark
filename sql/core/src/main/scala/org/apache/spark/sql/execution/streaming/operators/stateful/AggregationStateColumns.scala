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

package org.apache.spark.sql.execution.streaming.operators.stateful

import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.execution.streaming.state.{StateStoreColFamilySchema, StateStoreErrors, StateStoreId}
import org.apache.spark.sql.types.{MetadataBuilder, StructType}

/**
 * Streaming aggregation stores aggregation buffers by position. Buffer columns of different
 * aggregates can have the same name and type, so the schema alone cannot tell them apart when a
 * query change reorders the aggregates. This records the owning aggregate in the metadata of each
 * buffer column, and rejects a restart that holds the same aggregates in another order.
 */
object AggregationStateColumns {
  val AGGREGATE_KEY = "__aggregate"

  /**
   * @param valueSchema schema of the state value
   * @param valueAttributes attributes of the state value, in the order of `valueSchema`
   * @param aggregates aggregates whose buffers are stored
   */
  def withAggregates(
      valueSchema: StructType,
      valueAttributes: Seq[Attribute],
      aggregates: Seq[AggregateExpression]): StructType = {
    val owners = aggregates.flatMap { aggregate =>
      aggregate.aggregateFunction.inputAggBufferAttributes.map(_.exprId -> aggregate.sql)
    }.toMap
    StructType(valueSchema.fields.zip(valueAttributes).map { case (field, attribute) =>
      owners.get(attribute.exprId).map { owner =>
        field.copy(metadata = new MetadataBuilder()
          .withMetadata(field.metadata)
          .putString(AGGREGATE_KEY, owner)
          .build())
      }.getOrElse(field)
    })
  }

  /**
   * Fails if the new schema holds the recorded aggregates in another order. Other differences are
   * left to the schema compatibility check, so that renaming a column stays allowed. A checkpoint
   * written without this record is accepted as before.
   */
  def checkSameOrder(
      storeId: StateStoreId,
      oldSchema: StateStoreColFamilySchema,
      newSchema: StateStoreColFamilySchema): Unit = {
    def aggregates(schema: StructType): Seq[String] = schema.fields.toSeq.collect {
      case field if field.metadata.contains(AGGREGATE_KEY) =>
        field.metadata.getString(AGGREGATE_KEY)
    }

    val before = aggregates(oldSchema.valueSchema)
    val after = aggregates(newSchema.valueSchema)
    if (before != after && before.sorted == after.sorted) {
      throw StateStoreErrors.stateStoreValueSchemaNotCompatible(
        before.mkString("aggregates in order [", ", ", "]"),
        after.mkString("aggregates in order [", ", ", "]"))
    }
  }
}
