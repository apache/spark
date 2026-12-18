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

package org.apache.spark.sql.catalyst.util

import org.apache.spark.SparkException
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeSet, BoundReference, Expression, ExprId, UnsafeProjection}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, CharType, DataType, MapType, StringHelper, StringType, StructType, VarcharType}
import org.apache.spark.unsafe.types.UTF8String

/**
 * The read-side normalization that a scan applies to the CHAR and VARCHAR values it returns.
 */
private[sql] sealed trait CharVarcharReadMode

private[sql] object CharVarcharReadMode {

  /** The read-side CHAR padding, when standard semantics are off. Applies to CHAR only. */
  case object Padding extends CharVarcharReadMode

  /**
   * The read-side CHAR and VARCHAR checks, when standard semantics are on. They pad a CHAR value
   * that is shorter than its length, trim the trailing spaces of a CHAR or VARCHAR value that is
   * longer than its length down to that length, and fail with EXCEED_LIMIT_LENGTH when the value
   * is still longer.
   */
  case object Check extends CharVarcharReadMode

  /**
   * Returns the mode for the given configs, or None if the values are not normalized.
   *
   * It must be called where the plan is analyzed, as `ApplyCharTypePadding` does. Standard
   * semantics are persisted with a view, so only the analysis of the view body sees the value that
   * the view was created with.
   */
  def fromConf(conf: SQLConf): Option[CharVarcharReadMode] = {
    if (conf.charVarcharAsString && !conf.charVarcharStandardSemantics) {
      None
    } else if (conf.charVarcharStandardSemantics) {
      Some(Check)
    } else if (conf.readSideCharPadding) {
      Some(Padding)
    } else {
      None
    }
  }
}

/**
 * How an analyzed V2 table read would handle CHAR/VARCHAR, even if it has no such columns yet.
 * A flag-off relation cache hit keeps the input types of the cached leaf (`tableFirstClassTypes`),
 * while its read projection uses the current setting (`firstClassTypes`). `trustNestedNotNull`
 * records [[CharVarcharUtils.trustsNestedNotNull]] at analysis, which decides whether the read
 * keeps the nested NOT NULL of a column and so whether a scan can own the read.
 */
private[sql] case class CharVarcharReadPolicy(
    mode: Option[CharVarcharReadMode],
    inScan: Boolean,
    firstClassTypes: Boolean,
    tableFirstClassTypes: Boolean,
    trustNestedNotNull: Boolean)

private[sql] object CharVarcharReadPolicy {
  def fromConf(conf: SQLConf): CharVarcharReadPolicy = {
    val firstClassTypes = conf.charVarcharFirstClassTypes
    CharVarcharReadPolicy(
      CharVarcharReadMode.fromConf(conf),
      conf.getConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED),
      firstClassTypes,
      tableFirstClassTypes = firstClassTypes,
      trustNestedNotNull = CharVarcharUtils.trustsNestedNotNull(conf))
  }
}

/**
 * A column of a scan output whose values the scan normalizes.
 *
 * @param ordinal the position of the column in the scan output
 * @param rawType the CHAR or VARCHAR type of the column, including the CHAR and VARCHAR types of
 *                its nested fields, elements, keys and values, restricted to the fields that the
 *                column has in the output the descriptor was derived from. A descriptor derived
 *                after nested schema pruning normalizes only the remaining fields; a descriptor
 *                derived before pruning fails in normalizedExprs for a column whose fields the
 *                pruning removed.
 */
private[sql] case class NormalizedColumn(ordinal: Int, rawType: DataType)

/**
 * The read-side normalization of a scan output: the columns whose values the scan must normalize,
 * with their raw types, and the mode that applies to them.
 *
 * A scan is meant to derive it from its output attributes and to apply it to the rows or the
 * columnar batches it returns, so that the scan keeps ordinary attributes in the logical plan,
 * without a normalization projection above it. With spark.sql.charVarchar.readSideInScan.enabled
 * off, or for unsupported relations such as external lookups, ApplyCharTypePadding adds the
 * ordinary projection. With it on:
 *
 *  - V1 legacy row scans copy their output and normalize the columns the query reads before a
 *    Spark filter runs. A rejected row can therefore fail a length or duplicate-map-key check.
 *  - V1 Parquet and ORC can normalize top-level values on access in a columnar batch. Nested
 *    normalization uses rows. Storage filters can use columns the scan does not normalize.
 *    The file-source metadata-only optimization cannot answer from a normalized partition column.
 *  - PrepareHiveScanRead admits a direct selection of distinct columns, including partition
 *    columns. A filter may run first if it uses only safe predicates on unnormalized scalars.
 *  - PrepareV2ScanRead admits unfiltered whole rows of strings, binary values and JVM primitives
 *    in source order. Local scans and V1 fallback can pad; only native row-only batch scans run
 *    length checks in the scan. In padding mode, V2 batch readers may be offered filters with
 *    explicit padding on top-level CHAR columns analyzed without first-class CHAR/VARCHAR types.
 *    Under standard semantics, readers may prune on top-level CHAR comparisons that account for
 *    trailing blanks. Spark rechecks surviving rows.
 *  - V2 streaming scans keep the mode captured at analysis. Filters on normalized values stay
 *    in Spark; checks that a filter or expression may skip run only when the value is used.
 *
 * Hive and V2 batch reads restore the projection before optimization for other query shapes,
 * excluded rules, or optimizer and planner extensions. This preserves decoding and check order.
 *
 * The descriptor holds no attributes, so it does not depend on the attribute IDs of the scan.
 * It is only valid for the output it was derived from, which a scan passes where the layout of
 * its rows matters.
 *
 * @param mode the read-side normalization that applies to the columns
 * @param columns the columns to normalize, in ascending order of ordinal
 * @param trustNestedNotNull whether the normalization keeps the nested NOT NULL that the type of
 *                           a column declares, see [[CharVarcharUtils.trustsNestedNotNull]]. A
 *                           DSv2 relation's descriptor takes it from the read policy recorded at
 *                           analysis; a Hive or V1 relation's takes it from the session when the
 *                           descriptor is derived. A scan builds the normalization when it
 *                           executes, so the descriptor carries it.
 */
private[sql] case class CharVarcharReadNormalization(
    mode: CharVarcharReadMode,
    columns: Seq[NormalizedColumn],
    trustNestedNotNull: Boolean = true) {

  require(columns.map(_.ordinal).sliding(2).forall {
    case Seq(previous, next) => previous < next
    case _ => true
  }, s"The columns to normalize must be in ascending order of ordinal: $columns")

  private lazy val rawTypeByOrdinal: Map[Int, DataType] =
    columns.map(column => column.ordinal -> column.rawType).toMap

  /**
   * Returns one expression per column of `input`, which must be the output that the descriptor
   * was derived from: the normalization of the columns in the descriptor, and a reference to the
   * other columns. A scan can fold them into its own projection, or evaluate the normalization of
   * a single column. The normalization returns CHAR/VARCHAR or STRING as the type of the column
   * does.
   *
   * It only checks that each column in the descriptor exists in `input` and has the shape of its
   * raw type, ignoring nullability and reading CHAR and VARCHAR as STRING, and fails with an
   * IllegalArgumentException otherwise. It does not compare the number of columns or the columns
   * it does not normalize, and cannot tell apart two columns of the same shape, so the caller has
   * to pass the output the descriptor came from.
   */
  def normalizedExprs(input: Seq[Attribute]): Seq[Expression] = {
    columns.foreach { column =>
      require(column.ordinal < input.length,
        s"The output has ${input.length} columns, but column ${column.ordinal} is normalized")
      val dataType = input(column.ordinal).dataType
      require(
        DataType.equalsIgnoreNullability(
          CharVarcharUtils.replaceCharVarcharWithStringAlways(column.rawType),
          CharVarcharUtils.replaceCharVarcharWithStringAlways(dataType)),
        s"The raw type ${column.rawType} does not match the type $dataType of column " +
          s"${column.ordinal}")
    }
    input.zipWithIndex.map { case (attr, ordinal) =>
      val ref = BoundReference(ordinal, attr.dataType, attr.nullable)
      rawTypeByOrdinal.get(ordinal) match {
        case Some(rawType) =>
          lazy val firstClassTypes = CharVarcharUtils.hasCharVarchar(attr.dataType)
          CharVarcharUtils.addPaddingForScan(
            ref, rawType, mode, firstClassTypes, trustNestedNotNull)
        case None =>
          ref
      }
    }
  }

  /**
   * Returns a projection that normalizes the columns of rows laid out as `input`, which must be
   * the output that the descriptor was derived from, and passes the other columns through. The
   * projection is not thread-safe, so each caller creates its own.
   */
  def rowProjection(input: Seq[Attribute]): UnsafeProjection = {
    UnsafeProjection.create(normalizedExprs(input))
  }

  /** All columns to normalize are CHAR or VARCHAR, not structs, arrays or maps containing them. */
  def isTopLevel: Boolean =
    columns.forall(c => c.rawType.isInstanceOf[CharType] || c.rawType.isInstanceOf[VarcharType])

  private lazy val mapKeyColumns: Seq[NormalizedColumn] = columns.filter { column =>
    column.rawType.existsRecursively {
      case m: MapType => CharVarcharReadNormalization.needsNormalization(m.keyType, mode)
      case _ => false
    }
  }

  /** Whether normalizing a referenced column can make distinct map keys equal. */
  def normalizesMapKeys(output: Seq[Attribute], references: AttributeSet): Boolean =
    mapKeyColumns.exists(c => references.contains(output(c.ordinal)))

  /** Columns whose length check or duplicate map key check can fail on read. */
  def failableColumns: Seq[NormalizedColumn] = mode match {
    case CharVarcharReadMode.Check => columns
    case CharVarcharReadMode.Padding if mapKeyColumns.nonEmpty &&
        SQLConf.get.getConf(SQLConf.MAP_KEY_DEDUP_POLICY) == SQLConf.MapKeyDedupPolicy.EXCEPTION =>
      mapKeyColumns
    case _ => Nil
  }

  /**
   * Whether a scan can normalize its columnar batches as well as its rows. It can if each column
   * to normalize is a top-level CHAR or VARCHAR column, which [[columnarFunctions]] normalizes one
   * value at a time. A nested column (a struct, array or map with CHAR or VARCHAR fields) needs
   * the expressions of [[normalizedExprs]]. A scan that checks values also uses the row path
   * when its filter starts with a conjunct that can be evaluated unconditionally on raw columns
   * (`filtersBeforeChecks`, see `FileSourceStrategy.hasFiltersBeforeChecks`). A null check that
   * another conjunct implies neither counts as a raw filter nor ends the run of raw filters.
   * A checking scan also uses rows when whole-stage code generation does not compile its filter
   * (not `filterCompiles`), so it can apply the filter to raw values first. Top-level padding
   * cannot fail, so a padding scan can still return batches. An uncompiled filter reads each
   * batch row before it is copied; on rejected rows, only the values the filter reads are padded.
   */
  def supportsColumnar(filtersBeforeChecks: Boolean, filterCompiles: Boolean): Boolean = {
    isTopLevel &&
      (mode == CharVarcharReadMode.Padding || (!filtersBeforeChecks && filterCompiles))
  }

  /**
   * The normalization of each column to normalize, as pairs of the ordinal of the column and the
   * function that normalizes one of its non-null values. Every column must be top-level, see
   * [[isTopLevel]]; otherwise it fails with an IllegalArgumentException. The caller decides with
   * [[supportsColumnar]] whether the batch path applies, and handles nulls. The functions are the
   * ones that the expressions of [[normalizedExprs]] call on a top-level column, so the batch and
   * the row paths agree.
   */
  def columnarFunctions: Seq[(Int, UTF8String => UTF8String)] = {
    require(isTopLevel, s"The columns to normalize are not top-level: $columns")
    columns.map { column =>
      val normalize: UTF8String => UTF8String = (column.rawType, mode) match {
        case (c: CharType, CharVarcharReadMode.Padding) =>
          value => CharVarcharCodegenUtils.readSidePadding(value, c.length)
        case (c: CharType, CharVarcharReadMode.Check) =>
          value => CharVarcharCodegenUtils.charTypeReadSideCheck(value, c.length)
        case (v: VarcharType, CharVarcharReadMode.Check) =>
          value => CharVarcharCodegenUtils.varcharTypeReadSideCheck(value, v.length)
        case (rawType, _) =>
          throw SparkException.internalError(
            s"No read-side normalization of the type ${rawType.catalogString} under $mode")
      }
      column.ordinal -> normalize
    }
  }
}

private[sql] object CharVarcharReadNormalization {

  /**
   * Derives the read-side normalization of a scan output under `mode`, or None if no column of the
   * output needs it. A column needs it if the normalization rewrites or checks its values, so that
   * a column of only VARCHAR under the padding mode does not.
   *
   * The column's metadata supplies its declared CHAR/VARCHAR leaves; `output` supplies the
   * layout and the types of the values that normalization passes through.
   */
  def fromOutput(
      mode: CharVarcharReadMode,
      output: Seq[Attribute],
      trustNestedNotNull: Boolean = CharVarcharUtils.trustsNestedNotNull(SQLConf.get))
      : Option[CharVarcharReadNormalization] = {
    val columns = output.zipWithIndex.flatMap { case (attr, ordinal) =>
      CharVarcharUtils.getRawType(attr.dataType, attr.metadata)
        .map(pruneRawType(_, attr.dataType))
        .filter(needsNormalization(_, mode))
        .map(NormalizedColumn(ordinal, _))
    }
    if (columns.isEmpty) {
      None
    } else {
      Some(CharVarcharReadNormalization(mode, columns, trustNestedNotNull))
    }
  }

  /**
   * The normalization of a scan with output attributes `scanOutput`, given the output of its
   * relation. The scan's attributes may take their metadata from the schema of the data, which may
   * lack the raw types that the relation output carries, so the raw types come from the relation
   * attribute with the same exprId. A column that `isRead` rejects, such as a partition column
   * that the query does not use, is left as it is: nothing consumes its value, so the scan does
   * not pay for its normalization, or fail on its check.
   */
  def fromScanOutput(
      mode: CharVarcharReadMode,
      scanOutput: Seq[Attribute],
      relationOutput: Seq[Attribute],
      isRead: Attribute => Boolean = _ => true,
      trustNestedNotNull: Boolean = CharVarcharUtils.trustsNestedNotNull(SQLConf.get))
      : Option[CharVarcharReadNormalization] = {
    val relationAttrs = relationOutput.map(attr => attr.exprId -> attr).toMap
    fromOutput(mode, scanOutput.map { attr =>
      if (isRead(attr)) {
        relationAttrs.get(attr.exprId).fold(attr)(src => attr.withMetadata(src.metadata))
      } else {
        attr.withMetadata(CharVarcharUtils.cleanMetadata(attr.metadata))
      }
    }, trustNestedNotNull)
  }

  /**
   * The normalization of the output of a relation with read mode `mode`, or None if the relation
   * has no read mode or no column of its output needs it. A planning rule that sees the relation
   * derives it once and passes it to [[normalizedAttributes]] and [[refNormalizer]].
   */
  def ofRelation(
      mode: Option[CharVarcharReadMode],
      output: Seq[Attribute],
      trustNestedNotNull: Boolean = CharVarcharUtils.trustsNestedNotNull(SQLConf.get))
      : Option[CharVarcharReadNormalization] = {
    mode.flatMap(fromOutput(_, output, trustNestedNotNull))
  }

  /**
   * The output attributes that `normalization` normalizes. It must have been derived from
   * `output`, as [[ofRelation]] derives it.
   */
  def normalizedAttributes(
      normalization: Option[CharVarcharReadNormalization],
      output: Seq[Attribute]): Seq[Attribute] = {
    normalization.map(_.columns.map(column => output(column.ordinal))).getOrElse(Nil)
  }

  /**
   * Returns a function that replaces each column of `output` that `normalization` normalizes in a
   * filter by its normalized value, the value the scan returns. `normalization` must have been
   * derived from `output`, as [[ofRelation]] derives it. Partition pruning uses it, since the
   * reader sees only the raw partition values. The normalized values are derived once, for all
   * the filters of a relation.
   */
  def refNormalizer(
      normalization: Option[CharVarcharReadNormalization],
      output: Seq[Attribute]): Expression => Expression = {
    val exprs: Map[ExprId, Expression] = (for {
      n <- normalization.toSeq
      column <- n.columns
    } yield {
      val attr = output(column.ordinal)
      attr.exprId -> CharVarcharUtils.addPaddingForScan(attr, column.rawType, n.mode,
        CharVarcharUtils.hasCharVarchar(attr.dataType), n.trustNestedNotNull)
    }).toMap
    if (exprs.isEmpty) {
      identity
    } else {
      // transformUp: the replacement refers to the same attribute, so it must not be revisited.
      _.transformUp {
        case a: Attribute if exprs.contains(a.exprId) => exprs(a.exprId)
      }
    }
  }

  // The padding applies to CHAR only, and the checks to CHAR and VARCHAR, wherever they are nested
  // in structs, arrays and maps, as CharVarcharUtils.addPaddingForScan applies them.
  private def needsNormalization(rawType: DataType, mode: CharVarcharReadMode): Boolean = {
    mode match {
      case CharVarcharReadMode.Padding => rawType.existsRecursively(_.isInstanceOf[CharType])
      case CharVarcharReadMode.Check => CharVarcharUtils.hasCharVarchar(rawType)
    }
  }

  // The reader can prune or reorder fields and report a different type for an untouched leaf
  // (e.g. a collated STRING beside a CHAR). Only the declared bounds drive normalization.
  private def pruneRawType(rawType: DataType, dataType: DataType): DataType = {
    (rawType, dataType) match {
      case (StructType(rawFields), StructType(fields)) =>
        StructType(fields.map { field =>
          val rawField = rawFields.find(_.name == field.name).getOrElse {
            throw mismatch(rawType, dataType)
          }
          field.copy(dataType = pruneRawType(rawField.dataType, field.dataType))
        })
      case (ArrayType(rawElement, _), a: ArrayType) =>
        a.copy(elementType = pruneRawType(rawElement, a.elementType))
      case (MapType(rawKey, rawValue, _), m: MapType) =>
        m.copy(keyType = pruneRawType(rawKey, m.keyType),
          valueType = pruneRawType(rawValue, m.valueType))
      case (_: CharType | _: VarcharType, _: StringType) =>
        rawType
      case (_: CharType | _: VarcharType, _) |
          (_: StructType | _: ArrayType | _: MapType, _) |
          (_, _: StructType | _: ArrayType | _: MapType) =>
        throw mismatch(rawType, dataType)
      // A bound that only the reader reported must not introduce a check or padding.
      case _ => StringHelper.plainStringType(dataType)
    }
  }

  private def mismatch(rawType: DataType, dataType: DataType): Throwable = {
    SparkException.internalError(
      s"The CHAR/VARCHAR type ${rawType.catalogString} does not describe the type " +
        s"${dataType.catalogString} of the column.")
  }
}
