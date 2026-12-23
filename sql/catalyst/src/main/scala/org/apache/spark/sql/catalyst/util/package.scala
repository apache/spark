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

package org.apache.spark.sql.catalyst

import java.io._
import java.nio.charset.StandardCharsets.UTF_8

import org.apache.spark.internal.Logging
import org.apache.spark.sql.catalyst.analysis.{FunctionRegistry, TempResolvedColumn}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.fileref.LoadFileContent
import org.apache.spark.sql.catalyst.expressions.objects.InvokeLike
import org.apache.spark.sql.catalyst.util.FieldMetadataUtils.FIELD_ID_METADATA_KEY
import org.apache.spark.sql.connector.catalog.MetadataColumn
import org.apache.spark.sql.types.{MetadataBuilder, NumericType, StringType, StructType}
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.{SparkErrorUtils, SparkStringUtils, Utils}

package object util extends Logging {

  /** Silences output to stderr or stdout for the duration of f */
  def quietly[A](f: => A): A = {
    val origErr = System.err
    val origOut = System.out
    try {
      System.setErr(new PrintStream((_: Int) => {}))
      System.setOut(new PrintStream((_: Int) => {}))

      f
    } finally {
      System.setErr(origErr)
      System.setOut(origOut)
    }
  }

  def resourceToBytes(
      resource: String,
      classLoader: ClassLoader = Utils.getSparkClassLoader): Array[Byte] = {
    val inStream = classLoader.getResourceAsStream(resource)
    try {
      inStream.readAllBytes()
    } finally {
      inStream.close()
    }
  }

  def resourceToString(
      resource: String,
      encoding: String = UTF_8.name(),
      classLoader: ClassLoader = Utils.getSparkClassLoader): String = {
    new String(resourceToBytes(resource, classLoader), encoding)
  }

  def stringToFile(file: File, str: String): File = {
    Utils.tryWithResource(new PrintWriter(file)) { out =>
      out.write(str)
    }
    file
  }

  def sideBySide(left: String, right: String): Seq[String] = {
    SparkStringUtils.sideBySide(left, right)
  }

  def sideBySide(left: Seq[String], right: Seq[String]): Seq[String] = {
    SparkStringUtils.sideBySide(left, right)
  }

  def stackTraceToString(t: Throwable): String = SparkErrorUtils.stackTraceToString(t)

  /**
   * Replaces attributes, string literals, complex type extractors with their pretty form so that
   * generated column names don't contain back-ticks or double-quotes.
   * In case value of `shouldTrimTempResolvedColumn` is true, trim [[TempResolvedColumn]]s from the
   * expression tree to avoid having it in an [[Alias]] name.
   */
  private def usePrettyExpression(
      e: Expression,
      shouldTrimTempResolvedColumn: Boolean = false): Expression = e transform {
    case u: UpdateFields if u.fieldOps.exists(_.isInstanceOf[UpdateNestedField]) =>
      val sql = u.sqlString(toPrettySQL(_, shouldTrimTempResolvedColumn), identity)
      if (u.checkInputDataTypes().isSuccess) {
        PrettyAttribute(sql, u.dataType)
      } else {
        PrettyAttribute(sql)
      }
    // A read of a file is an implementation detail of a cast of a FILE, so that a name shows the
    // cast as written, such as `upper(CAST(f AS STRING))`. Plans still show the read.
    case l: LoadFileContent => usePrettyExpression(l.child, shouldTrimTempResolvedColumn)
    // A reference to a common expression of a `With` shows the expression it stands for. That
    // expression was saved when the reference was created, outside the plan, so it can still hold
    // the `TempResolvedColumn`s that the analyzer later removes from the plan.
    case r: CommonExpressionRef if r.definitionCreatedFrom.isDefined =>
      usePrettyExpression(
        trimTempResolvedColumn(r.definitionCreatedFrom.get), shouldTrimTempResolvedColumn)
    case a: Attribute => new PrettyAttribute(a)
    case Literal(s: UTF8String, StringType) => PrettyAttribute(s.toString, StringType)
    case Literal(v, t: NumericType) if v != null => PrettyAttribute(v.toString, t)
    case Literal(null, dataType) => PrettyAttribute("NULL", dataType)
    case e: GetStructField =>
      e.child.dataType match {
        case st: StructType =>
          val name = e.name.getOrElse(st(e.ordinal).name)
          PrettyAttribute(
            usePrettyExpression(e.child, shouldTrimTempResolvedColumn).sql + "." + name,
            st(e.ordinal).dataType
          )
        case _ =>
          // Child type was changed by a plan transformation.
          val name = e.name.getOrElse(s"_${e.ordinal}")
          PrettyAttribute(
            usePrettyExpression(e.child, shouldTrimTempResolvedColumn).sql + "." + name,
            e.child.dataType
          )
      }
    case e: GetArrayStructFields =>
      PrettyAttribute(
        s"${usePrettyExpression(e.child, shouldTrimTempResolvedColumn)}.${e.field.name}",
        e.dataType
      )
    case r: InheritAnalysisRules =>
      val proposedParameters = if (shouldTrimTempResolvedColumn) {
        r.parameters.map(trimTempResolvedColumn)
      } else {
        r.parameters
      }
      PrettyAttribute(
        name = r.makeSQLString(
          proposedParameters.map(parameter => toPrettySQL(parameter, shouldTrimTempResolvedColumn))
        ),
        dataType = r.dataType
      )
    case d: DelegateExpression =>
      // `inputs` are display-only metadata, not children, so `transform` never descends into them.
      // Render the high-level call with each input prettified (qualifiers stripped, string literals
      // unquoted, ...) so generated column names match the pre-delegate function, e.g. the column
      // name for `right(c7, 2)` stays `right(c7, 2)` rather than `right(spark_catalog....c7, 2)`.
      // Like the `InheritAnalysisRules` branch above, pre-trim `TempResolvedColumn` from the
      // inputs when requested: `usePrettyExpression` has no marker case, so `toPrettySQL` alone
      // would leave `tempresolvedcolumn(...)` wrapping the child (e.g. an aggregate/HAVING alias
      // would become `count(right(tempresolvedcolumn(v), 1))` instead of `count(right(v, 1))`).
      val prettyInputs = if (shouldTrimTempResolvedColumn) {
        d.inputs.map(trimTempResolvedColumn)
      } else {
        d.inputs
      }
      PrettyAttribute(
        name = s"${d.name}(${prettyInputs
            .map(i => toPrettySQL(i, shouldTrimTempResolvedColumn)).mkString(", ")})",
        dataType = d.dataType
      )
    case c: Cast if !c.containsTag(Cast.USER_SPECIFIED_CAST) =>
      PrettyAttribute(usePrettyExpression(c.child, shouldTrimTempResolvedColumn).sql, c.dataType)
    // A V2 function's magic method registered under a function name, e.g. by `CREATE FUNCTION`.
    case i: InvokeLike if i.getTagValue(FunctionRegistry.FUNC_ALIAS).isDefined =>
      val args = i.arguments.map(toPrettySQL(_, shouldTrimTempResolvedColumn))
      PrettyAttribute(s"${i.prettyName}(${args.mkString(", ")})", i.dataType)
    case j: RoutedSqlJsonExpression =>
      // Column names are for display and never reparsed, so render the clean clause-free form, not
      // the canonical `sql` that appends a round-trip-only default clause. Render children in place
      // rather than substituting the node's children, so the raw-vs-quoted splice decisions (which
      // key off each child's identity) are unchanged and no synthetic `FORMAT JSON` leaks in.
      PrettyAttribute(
        j.sqlString(
          forceBuiltinOwnership = false,
          usePrettyExpression(_, shouldTrimTempResolvedColumn).sql),
        j.dataType)
    case p: PythonFuncExpression => PrettyPythonUDF(p.name, p.dataType, p.children)
    // Present a transpiled UDF exactly like the UDF it wraps, so auto-generated
    // column names stay `f(a)` whether or not transpilation engages (the node
    // carries the rewrite options as extra children, which must not leak into
    // user-visible names).
    case t: TranspiledPythonUDF => PrettyPythonUDF(t.name, t.dataType, t.pythonUDFExpr.children)
  }

  def quoteIdentifier(name: String): String = {
    QuotingUtils.quoteIdentifier(name)
  }

  def quoteNameParts(name: Seq[String]): String = {
    QuotingUtils.quoteNameParts(name)
  }

  def quoteIfNeeded(part: String): String = {
    QuotingUtils.quoteIfNeeded(part)
  }

  def toPrettySQL(e: Expression, shouldTrimTempResolvedColumn: Boolean = false): String =
    usePrettyExpression(e, shouldTrimTempResolvedColumn).sql

  def escapeSingleQuotedString(str: String): String = {
    QuotingUtils.escapeSingleQuotedString(str)
  }

  /**
   * Format a sequence with semantics similar to calling .mkString(). Any elements beyond
   * maxNumToStringFields will be dropped and replaced by a "... N more fields" placeholder.
   *
   * @return the trimmed and formatted string.
   */
  def truncatedString[T](
      seq: Seq[T],
      start: String,
      sep: String,
      end: String,
      maxFields: Int): String = {
    SparkStringUtils.truncatedString(seq, start, sep, end, maxFields)
  }

  /** Shorthand for calling truncatedString() without start or end strings. */
  def truncatedString[T](seq: Seq[T], sep: String, maxFields: Int): String = {
    SparkStringUtils.truncatedString(seq, "", sep, "", maxFields)
  }

  /**
   * Helper method used to remove all the [[TempResolvedColumn]]s from the provided expression
   * tree.
   */
  def trimTempResolvedColumn(input: Expression): Expression = input.transform {
    case t: TempResolvedColumn => t.child
  }

  val METADATA_COL_ATTR_KEY = "__metadata_col"

  /**
   * If set, this metadata column can only be accessed with qualifiers, e.g. `qualifiers.col` or
   * `qualifiers.*`. If not set, metadata columns cannot be accessed via star.
   */
  val QUALIFIED_ACCESS_ONLY = "__qualified_access_only"

  /**
   * If set, this column can only be accessed under [[AggregateExpression]]. This is important when
   * resolving columns in ORDER BY and HAVING clauses on top of [[Aggregate]]. In this case we can
   * only reference attributes from grouping expressions, or attributes marked as
   * "__aggregated_access_only" under [[AggregateExpression]].
   */
  val AGGREGATED_ACCESS_ONLY = "__aggregated_access_only"

  implicit class MetadataColumnHelper(attr: Attribute) {

    def isMetadataCol: Boolean = MetadataAttribute.isValid(attr.metadata)

    def qualifiedAccessOnly: Boolean = attr.isMetadataCol &&
      attr.metadata.contains(QUALIFIED_ACCESS_ONLY) &&
      attr.metadata.getBoolean(QUALIFIED_ACCESS_ONLY)

    def aggregatedAccessOnly: Boolean = attr.metadata.contains(AGGREGATED_ACCESS_ONLY) &&
      attr.metadata.getBoolean(AGGREGATED_ACCESS_ONLY)

    def markAsQualifiedAccessOnly(): Attribute = attr.withMetadata(
      new MetadataBuilder()
        .withMetadata(attr.metadata)
        .putString(METADATA_COL_ATTR_KEY, attr.name)
        .putBoolean(QUALIFIED_ACCESS_ONLY, true)
        .build()
    )

    def markAsAggregatedAccessOnly(): Attribute = attr.withMetadata(
      new MetadataBuilder()
        .withMetadata(attr.metadata)
        .putBoolean(AGGREGATED_ACCESS_ONLY, true)
        .build()
    )

    def markAsAllowAnyAccess(): Attribute = {
      if (qualifiedAccessOnly) {
        attr.withMetadata(
          new MetadataBuilder()
            .withMetadata(attr.metadata)
            .remove(QUALIFIED_ACCESS_ONLY)
            .remove(AGGREGATED_ACCESS_ONLY)
            .build()
        )
      } else {
        attr
      }
    }
  }

  val AUTO_GENERATED_ALIAS = "__autoGeneratedAlias"

  val INTERNAL_METADATA_KEYS = Seq(
    AUTO_GENERATED_ALIAS,
    METADATA_COL_ATTR_KEY,
    QUALIFIED_ACCESS_ONLY,
    FIELD_ID_METADATA_KEY,
    FileSourceMetadataAttribute.FILE_SOURCE_METADATA_COL_ATTR_KEY,
    FileSourceConstantMetadataStructField.FILE_SOURCE_CONSTANT_METADATA_COL_ATTR_KEY,
    FileSourceGeneratedMetadataStructField.FILE_SOURCE_GENERATED_METADATA_COL_ATTR_KEY,
    MetadataColumn.PRESERVE_ON_DELETE,
    MetadataColumn.PRESERVE_ON_UPDATE,
    MetadataColumn.PRESERVE_ON_REINSERT,
    GeneratedColumn.GENERATION_EXPRESSION_METADATA_KEY,
    GeneratedColumn.AUTO_FILLED_GENERATED_COLUMN_METADATA_KEY,
    CharVarcharUtils.UNION_FIRST_SELECT_TYPE_METADATA_KEY,
    CharVarcharUtils.UNION_VARCHAR_NOT_WIDENED_METADATA_KEY
  )

  def removeInternalMetadata(schema: StructType, keepFieldIds: Boolean = false): StructType = {
    // The union keys can also be on nested struct fields, so drop them at every level.
    StructType(CharVarcharUtils.removeUnionMergeMetadata(schema).map { field =>
      var builder = new MetadataBuilder().withMetadata(field.metadata)
      INTERNAL_METADATA_KEYS.foreach { key =>
        // Column IDs are listed as internal so most paths drop them, but some paths (e.g. the v2
        // relation output) deliberately surface them, so allow callers to keep them.
        if (!(keepFieldIds && key == FIELD_ID_METADATA_KEY)) {
          builder = builder.remove(key)
        }
      }
      field.copy(metadata = builder.build())
    })
  }
}
