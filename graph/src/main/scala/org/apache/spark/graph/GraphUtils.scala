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

package org.apache.spark.graph

import scala.collection.mutable

import org.apache.spark.SparkContext
import org.apache.spark.sql.{Column, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression, GetStructField}
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.types.StructType

private[graph] object GraphUtils {

  /**
   * Finds the columns of `schema`, and the fields of its struct columns, that `exprs` reference.
   *
   * The expressions are analyzed against an empty relation with `schema`, so this runs no Spark
   * job and follows the analyzer rules: case sensitivity, SQL strings, stars, nested fields.
   *
   * Returns, for every referenced top-level column, the names of its referenced fields as they
   * are in `schema`. A struct column that is used as a whole maps to all its fields. A column
   * that is not a struct maps to an empty set. Columns that are not referenced are absent.
   *
   * @throws org.apache.spark.sql.AnalysisException
   *   if the expressions cannot be resolved against `schema`
   */
  def referencedFields(
      spark: SparkSession,
      schema: StructType,
      exprs: Seq[Column]): Map[String, Set[String]] = {
    val relation = spark.createDataFrame(java.util.List.of[Row](), schema)
    val analyzed = relation.select(exprs: _*).queryExecution.analyzed
    // Resolved attributes keep the name as written in the expression, e.g. "SRC" for "src" in a
    // case insensitive session, so names are taken from the relation by expression ID.
    val inputNames = analyzed
      .collectFirst { case r: LocalRelation => r.output }
      .get
      .map(a => a.exprId -> a.name)
      .toMap
    val refs = mutable.LinkedHashMap.empty[String, mutable.Set[String]]

    def allFields(attr: Attribute): Set[String] = attr.dataType match {
      case s: StructType => s.fieldNames.toSet
      case _ => Set.empty
    }

    def visit(e: Expression): Unit = e match {
      case GetStructField(attr: Attribute, ordinal, _) if inputNames.contains(attr.exprId) =>
        val field = attr.dataType.asInstanceOf[StructType](ordinal).name
        refs.getOrElseUpdate(inputNames(attr.exprId), mutable.Set.empty) += field
      case attr: Attribute if inputNames.contains(attr.exprId) =>
        refs.getOrElseUpdate(inputNames(attr.exprId), mutable.Set.empty) ++= allFields(attr)
      case _ => e.children.foreach(visit)
    }

    analyzed.foreach {
      case _: LocalRelation =>
      case node => node.expressions.foreach(visit)
    }
    refs.map { case (name, fields) => name -> fields.toSet }.toMap
  }

  // Spark job descriptions of iterative algorithms.

  /**
   * Sets the description of the next Spark jobs of the current thread to "<prefix>: <phase>".
   */
  def setJobDescription(spark: SparkSession, prefix: String, phase: String): Unit =
    spark.sparkContext.setJobDescription(s"$prefix: $phase")

  /** Runs `body`, then restores the job description of the caller, also when `body` throws. */
  def withRestoredJobDescription[T](spark: SparkSession)(body: => T): T = {
    val sc = spark.sparkContext
    val previous = sc.getLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION)
    try {
      body
    } finally {
      sc.setLocalProperty(SparkContext.SPARK_JOB_DESCRIPTION, previous)
    }
  }
}
