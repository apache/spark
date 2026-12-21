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

package org.apache.spark.sql.catalyst.streaming

import org.apache.spark.sql.catalyst.analysis.MultiInstanceRelation
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSet}
import org.apache.spark.sql.catalyst.plans.logical.{ExposesMetadataColumns, LeafNode, LeafNodeWithFailableOutput, LogicalPlan, Statistics}
import org.apache.spark.sql.catalyst.util.{CharPaddingMetadata, CharVarcharReadMode, CharVarcharReadNormalization, CharVarcharReadPolicy, CharVarcharUtils}
import org.apache.spark.sql.connector.catalog.{CatalogPlugin, Identifier, SupportsMetadataColumns, Table, TableProvider}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Implicits
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{CharType, MetadataBuilder, StructField, VarcharType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util.ArrayImplicits._

// We have to pack in the V1 data source as a shim, for the case when a source implements
// continuous processing (which is always V2) but only has V1 microbatch support. We don't
// know at read time whether the query is continuous or not, so we need to be able to
// swap a V1 relation back in.
/**
 * Used to link a [[Table]] into a streaming [[LogicalPlan]].
 *
 * Construct it with the companion `apply` or `create`, which capture `charVarcharRead` from the
 * session that resolves the source. The constructor only takes a value captured that way, for
 * example when copying an existing relation.
 */
case class StreamingRelationV2(
    source: Option[TableProvider],
    sourceName: String,
    table: Table,
    extraOptions: CaseInsensitiveStringMap,
    output: Seq[AttributeReference],
    catalog: Option[CatalogPlugin],
    identifier: Option[Identifier],
    v1Relation: Option[LogicalPlan],
    sourceIdentifyingName: StreamingSourceIdentifyingName,
    charVarcharRead: StreamingRelationV2.CharVarcharRead)
  extends LeafNodeWithFailableOutput with MultiInstanceRelation with ExposesMetadataColumns
  with HasStreamingSourceIdentifyingName {
  override lazy val resolved = v1Relation.forall(_.resolved)
  override def isStreaming: Boolean = true
  override def toString: String = sourceName

  // Print the parts, so that a stream that does not normalize prints nothing for them.
  override protected def stringArgs: Iterator[Any] = super.stringArgs.flatMap {
    case read: StreamingRelationV2.CharVarcharRead => Iterator(readNormalization, read.policy)
    case arg => Iterator(arg)
  }

  import DataSourceV2Implicits._

  // Derived from `output`, so that a copy with a different output, such as a connector's rule
  // that reorders or prunes it, normalizes the columns that copy has.
  private lazy val readNormalization = CharVarcharReadNormalization.ofRelation(
    charVarcharRead.mode, output, charVarcharRead.trustNestedNotNull)
  private def readPolicy = charVarcharRead.policy

  def charVarcharReadMode: Option[CharVarcharReadMode] = readNormalization.map(_.mode)

  // Captured with the read mode, whose padding it configures.
  def charVarcharTrustNestedNotNull: Boolean = readNormalization.forall(_.trustNestedNotNull)

  // A V1 fallback with no V2 policy reads the V1 batch as-is, so it must keep its policy in
  // the key. Without fallback only the effective normalization determines the results.
  override def doCanonicalize(): StreamingRelationV2 = {
    val canonical = super.doCanonicalize().asInstanceOf[StreamingRelationV2]
    val canonicalPolicy = readPolicy.filter(_ => v1Relation.nonEmpty)
    readNormalization match {
      case Some(normalization) =>
        // AttributeReference.canonicalized drops metadata. In a STRING output, only the
        // declaration at each normalized ordinal distinguishes e.g. CHAR(2) from VARCHAR(2).
        val attrs = canonical.output.toArray
        normalization.columns.foreach { column =>
          // A nested VARCHAR beside a padded CHAR is still untouched in padding mode.
          val declaration = normalization.mode match {
            case CharVarcharReadMode.Padding =>
              column.rawType.transformRecursively { case v: VarcharType => v.toStringType }
            case CharVarcharReadMode.Check => column.rawType
          }
          val metadata = new MetadataBuilder().putString(
            CharVarcharUtils.CHAR_VARCHAR_TYPE_STRING_METADATA_KEY, declaration.sql)
          attrs(column.ordinal) = attrs(column.ordinal).withMetadata(metadata.build())
        }
        canonical.copy(
          output = attrs.toImmutableArraySeq,
          charVarcharRead = charVarcharRead.copy(policy = canonicalPolicy))
      case None =>
        canonical.copy(charVarcharRead =
          StreamingRelationV2.CharVarcharRead(None, trustNestedNotNull = true, canonicalPolicy))
    }
  }

  override def failableOutputAttributes: AttributeSet =
    AttributeSet(readNormalization.toSeq.flatMap(_.failableColumns).map(c => output(c.ordinal)))

  override lazy val metadataOutput: Seq[AttributeReference] = table match {
    case hasMeta: SupportsMetadataColumns =>
      metadataOutputWithOutConflicts(
        StreamingRelationV2.readOutput(hasMeta.metadataColumns.toAttributes, readPolicy),
        hasMeta.canRenameConflictingMetadataColumns)
    case _ =>
      Nil
  }

  def withMetadataColumns(): StreamingRelationV2 = {
    val newMetadata = metadataOutput.filterNot(outputSet.contains)
    if (newMetadata.nonEmpty) {
      preserveAnalysis(copy(output = output ++ newMetadata))
    } else {
      this
    }
  }

  override def withSourceIdentifyingName(name: StreamingSourceIdentifyingName): LogicalPlan = {
    preserveAnalysis(copy(sourceIdentifyingName = name))
  }

  override def computeStats(): Statistics = Statistics(
    sizeInBytes = BigInt(conf.defaultSizeInBytes)
  )

  override def newInstance(): LogicalPlan =
    preserveAnalysis(copy(output = output.map(_.newInstance())))

  private def preserveAnalysis(copy: StreamingRelationV2): StreamingRelationV2 =
    if (analyzed) copy.withAnalyzedOutput(copy) else copy

  /** First-class output was already analyzed, independently of whether the scan normalizes it. */
  private[sql] def withAnalyzedOutput[T <: LeafNode](leaf: T): T = {
    StreamingRelationV2.withAnalyzedOutput(leaf, readNormalization.isDefined ||
      output.exists(a => CharVarcharUtils.hasCharVarchar(a.dataType)))
  }
}

object StreamingRelationV2 {
  /**
   * The CHAR/VARCHAR read handling that a stream captures when its source is resolved, so that
   * later analyses and the scans of each micro-batch or epoch read the same way regardless of
   * the session settings at that time.
   *
   * @param mode the mode in which the scan normalizes the relation's output, if it does
   * @param trustNestedNotNull whether that normalization trusts nested NOT NULL declarations
   * @param policy the captured read policy, kept only when a V1 fallback or metadata columns can
   *               still need it
   */
  case class CharVarcharRead private[streaming] (
      private[sql] val mode: Option[CharVarcharReadMode],
      private[sql] val trustNestedNotNull: Boolean,
      private[sql] val policy: Option[CharVarcharReadPolicy]) {
    // Replace the generated public `copy` and `apply`, which a private constructor keeps.
    private[streaming] def copy(
        mode: Option[CharVarcharReadMode] = mode,
        trustNestedNotNull: Boolean = trustNestedNotNull,
        policy: Option[CharVarcharReadPolicy] = policy): CharVarcharRead =
      new CharVarcharRead(mode, trustNestedNotNull, policy)
  }

  private[streaming] object CharVarcharRead {
    private[streaming] def apply(
        mode: Option[CharVarcharReadMode],
        trustNestedNotNull: Boolean,
        policy: Option[CharVarcharReadPolicy]): CharVarcharRead =
      new CharVarcharRead(mode, trustNestedNotNull, policy)
  }

  /** Resolve the declared table columns (not the Scan's physical read schema). */
  def create(
      source: Option[TableProvider],
      sourceName: String,
      table: Table,
      extraOptions: CaseInsensitiveStringMap,
      catalog: Option[CatalogPlugin],
      identifier: Option[Identifier],
      v1Relation: Option[LogicalPlan],
      sourceIdentifyingName: StreamingSourceIdentifyingName = Unassigned): StreamingRelationV2 = {
    import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
    apply(source, sourceName, table, extraOptions, table.columns.toOutputAttributes, catalog,
      identifier, v1Relation, sourceIdentifyingName)
  }

  // The replacement leaf has the analyzed stream's output. Do not validate its first-class
  // CHAR/VARCHAR types against a different configuration when analyzing a micro-batch or epoch.
  private[sql] def withAnalyzedOutput[T <: LeafNode](
      leaf: T,
      keepAnalyzed: Boolean): T = {
    if (keepAnalyzed) leaf.setAnalyzed()
    leaf
  }

  def apply(
      source: Option[TableProvider],
      sourceName: String,
      table: Table,
      extraOptions: CaseInsensitiveStringMap,
      output: Seq[AttributeReference],
      catalog: Option[CatalogPlugin],
      identifier: Option[Identifier],
      v1Relation: Option[LogicalPlan],
      sourceIdentifyingName: StreamingSourceIdentifyingName = Unassigned): StreamingRelationV2 = {
    // Capture the policy while resolving the source. A later analysis can expose metadata
    // columns, and the query can start and plan its scans under different session settings.
    val conf = SQLConf.get
    val policy = Option.when(conf.getConf(SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED))(
      CharVarcharReadPolicy.fromConf(conf))
    val analyzedOutput = readOutput(output, policy)
    val retainedPolicy = policy.filter(_ =>
      v1Relation.nonEmpty || table.isInstanceOf[SupportsMetadataColumns])
    new StreamingRelationV2(source, sourceName, table, extraOptions, analyzedOutput,
      catalog, identifier, v1Relation, sourceIdentifyingName,
      CharVarcharRead(policy.flatMap(_.mode), policy.forall(_.trustNestedNotNull), retainedPolicy))
  }

  private def readOutput(
      output: Seq[AttributeReference],
      policy: Option[CharVarcharReadPolicy]): Seq[AttributeReference] = {
    policy.fold(output) { p =>
      output.map { attr =>
        val field = StructField(attr.name, attr.dataType, attr.nullable, attr.metadata)
        // A connector's annotated STRING is still a STRING in the streaming schema.
        // The metadata supplies the declared bound for normalizing its values.
        val read = CharVarcharUtils.charVarcharField(field, p.firstClassTypes)
        if (CharVarcharUtils.getRawType(read.metadata)
            .exists(_.existsRecursively(_.isInstanceOf[CharType]))) {
          val padding = CharPaddingMetadata
          attr.withDataType(read.dataType).withMetadata(
            padding.mark(read.metadata, if (p.mode.isDefined) padding.Padded else padding.Raw))
        } else if (read eq field) {
          attr
        } else {
          attr.withDataType(read.dataType).withMetadata(read.metadata)
        }
      }
    }
  }
}
