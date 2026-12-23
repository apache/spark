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

package org.apache.spark.sql.sources

import org.apache.hadoop.fs.Path

import org.apache.spark.sql.{DataFrame, SaveMode, SQLContext}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, InMemoryFileIndex}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.types.StructType

/**
 * A test source whose relation is both a file source relation and an [[InsertableRelation]]. It
 * reads the Parquet files of column `i INT` under the `path` option, and an insert into it writes
 * Parquet files there. An INSERT into such a relation plans an InsertIntoDataSourceCommand, while
 * a read of it plans a file source scan.
 */
class InsertableFileSource extends RelationProvider {
  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String]): BaseRelation = {
    val spark = sqlContext.sparkSession
    val path = new Path(parameters("path"))
    new HadoopFsRelation(
      location = new InMemoryFileIndex(spark, Seq(path), Map.empty, None),
      partitionSchema = new StructType(),
      dataSchema = new StructType().add("i", "int"),
      bucketSpec = None,
      fileFormat = new ParquetFileFormat,
      options = Map.empty)(spark) with InsertableRelation {
      override def insert(data: DataFrame, overwrite: Boolean): Unit = {
        data.write.mode(if (overwrite) SaveMode.Overwrite else SaveMode.Append)
          .parquet(path.toString)
      }
    }
  }
}

/**
 * A test source whose relation is an [[InsertableRelation]] that is not a file source relation.
 * An insert into it keeps no data. The relation does not override `toString`, so its string is
 * its class name and an object hash, which changes from run to run.
 */
class PlainInsertableSource extends SchemaRelationProvider {
  override def createRelation(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      schema: StructType): BaseRelation = new PlainInsertableRelation(schema, sqlContext)
}

class PlainInsertableRelation(
    override val schema: StructType,
    @transient override val sqlContext: SQLContext)
  extends BaseRelation with InsertableRelation {
  override def insert(data: DataFrame, overwrite: Boolean): Unit = {}
}
