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

  /**
   * If set, no column reference by name resolves to this column, as the name lookup of
   * [[org.apache.spark.sql.catalyst.expressions.AttributeSeq]] skips it, and the analysis error
   * for an unresolved column (CheckAnalysis.failUnresolvedAttribute) never proposes it. The
   * analyzer sets it on the columns that it adds below a generator to evaluate the lateral column
   * aliases and outer references that the generator reads, and removes it once the query is
   * resolved.
   */
  val HIDDEN_FROM_NAME_LOOKUP = "__hidden_from_name_lookup"

  /**
   * The analyzer evaluates the lateral column aliases with a window function that a generator
   * reads below that generator. Each such alias of the SELECT list then reads its column through
   * an attribute whose metadata holds this key, and lists the key among its non-inheritable
   * metadata keys, so that the alias's own metadata does not hold it. The value holds the names of
   * these aliases and the generator, which the analyzer reports if it extracts another generator
   * from the same SELECT list. The analyzer removes it once the query is resolved.
   */
  val WINDOW_ALIAS_BELOW_GENERATOR = "__window_alias_below_generator"

  /**
   * The analyzer adds this key to the non-inheritable metadata keys of the window function
   * aliases of a SELECT list once it extracted a generator from the SELECT list. No metadata
   * holds the key, so the alias's metadata stays unchanged. The analyzer removes it once the
   * query is resolved.
   */
  val GENERATOR_EXTRACTED_FROM_SELECT_LIST = "__generator_extracted_from_select_list"

  implicit class MetadataColumnHelper(attr: Attribute) {

    def isMetadataCol: Boolean = MetadataAttribute.isValid(attr.metadata)

    def hiddenFromNameLookup: Boolean = attr.metadata.contains(HIDDEN_FROM_NAME_LOOKUP) &&
      attr.metadata.getBoolean(HIDDEN_FROM_NAME_LOOKUP)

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
    HIDDEN_FROM_NAME_LOOKUP,
    WINDOW_ALIAS_BELOW_GENERATOR,
    FIELD_ID_METADATA_KEY,
    FileSourceMetadataAttribute.FILE_SOURCE_METADATA_COL_ATTR_KEY,
    FileSourceConstantMetadataStructField.FILE_SOURCE_CONSTANT_METADATA_COL_ATTR_KEY,
    FileSourceGeneratedMetadataStructField.FILE_SOURCE_GENERATED_METADATA_COL_ATTR_KEY,
    MetadataColumn.PRESERVE_ON_DELETE,
    MetadataColumn.PRESERVE_ON_UPDATE,
    MetadataColumn.PRESERVE_ON_REINSERT,
    GeneratedColumn.GENERATION_EXPRESSION_METADATA_KEY,
    GeneratedColumn.AUTO_FILLED_GENERATED_COLUMN_METADATA_KEY
  )

  def removeInternalMetadata(schema: StructType, keepFieldIds: Boolean = false): StructType = {
    StructType(schema.map { field =>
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
