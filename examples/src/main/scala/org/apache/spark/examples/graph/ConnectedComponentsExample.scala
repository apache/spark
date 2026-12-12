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

package org.apache.spark.examples.graph

import java.nio.file.Files

import org.apache.spark.graph.GraphFrame
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, collect_set, count, sort_array}

/**
 * An example of connected components (`GraphFrame.connectedComponents`) for entity resolution:
 * which customer records belong to the same person?
 *
 * The vertices are customer records from several systems, and an edge links two records that
 * share an email or a phone number. Records that are linked directly or through other records
 * are in the same connected component, so each component is one person.
 *
 * The example shows both kinds of components: the default pseudo-random `LONG` component IDs,
 * which are enough as a person key in most entity resolution pipelines, and the record IDs as
 * labels, i.e. the minimal record ID of each person, which is readable but costs one more
 * aggregation and join.
 *
 * Run with
 * {{{
 * bin/run-example graph.ConnectedComponentsExample
 * }}}
 */
object ConnectedComponentsExample {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName(s"${this.getClass.getSimpleName}")
      .getOrCreate()
    import spark.implicits._

    // The algorithm stores intermediate data in Parquet files in this directory. When it is not
    // set, the checkpoint directory of the SparkContext is used.
    spark.conf.set("spark.graph.workDir", Files.createTempDirectory("graph-work").toString)

    val records = Seq(
      ("crm-1", "CRM", "Ann Smith"),
      ("shop-7", "Shop", "A. Smith"),
      ("support-3", "Support", "Anna Smith"),
      ("crm-2", "CRM", "Bob Jones"),
      ("shop-9", "Shop", "Robert Jones"),
      ("crm-3", "CRM", "Carol White")).toDF("id", "system", "name")

    // The links between records, with the shared contact.
    val links = Seq(
      ("crm-1", "shop-7", "email ann@example.com"),
      ("shop-7", "support-3", "phone +1-555-0100"),
      ("crm-2", "shop-9", "email bob@example.com")).toDF("src", "dst", "shared")

    val customers = GraphFrame(records, links)

    // One row per record with its component. By default the component is a pseudo-random LONG
    // component ID: the same for all the records of a person and distinct between persons. The
    // component IDs say nothing about the records, but they are enough as a person key, and they
    // are the cheapest to compute. With string record IDs, they depend on
    // spark.sql.shuffle.partitions (here the default, 200); with integral IDs they do not.
    val componentIds = customers.connectedComponents.run()
    people(customers, componentIds).show(truncate = false)
    // +--------------------+-------+--------------------+---------------------------------+
    // |person              |records|systems             |names                            |
    // +--------------------+-------+--------------------+---------------------------------+
    // |-6930189656437147358|3      |[CRM, Shop, Support]|[A. Smith, Ann Smith, Anna Smith]|
    // |-1015326313661751185|1      |[CRM]               |[Carol White]                    |
    // |-413440551134617612 |2      |[CRM, Shop]         |[Bob Jones, Robert Jones]        |
    // +--------------------+-------+--------------------+---------------------------------+

    // The record IDs as the labels of the components: the minimal record ID of each person, with
    // the type of the record IDs.
    val minimalIds = customers.connectedComponents
      .setUseLabelsAsComponents(true)
      .run()
    people(customers, minimalIds).show(truncate = false)
    // +------+-------+--------------------+---------------------------------+
    // |person|records|systems             |names                            |
    // +------+-------+--------------------+---------------------------------+
    // |crm-1 |3      |[CRM, Shop, Support]|[A. Smith, Ann Smith, Anna Smith]|
    // |crm-2 |2      |[CRM, Shop]         |[Bob Jones, Robert Jones]        |
    // |crm-3 |1      |[CRM]               |[Carol White]                    |
    // +------+-------+--------------------+---------------------------------+

    spark.stop()
  }

  /**
   * The records of every person. The result of connected components has only the "id" and
   * "component" columns, so the record columns are joined back.
   */
  private def people(customers: GraphFrame, components: DataFrame): DataFrame = {
    customers
      .joinVertices(components)
      .vertices
      .groupBy(col("component").as("person"))
      .agg(
        count("*").as("records"),
        sort_array(collect_set(col("system"))).as("systems"),
        sort_array(collect_set(col("name"))).as("names"))
      .orderBy("person")
  }
}
