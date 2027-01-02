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

package org.apache.spark.sql.pipelines.graph

import org.apache.spark.sql.Row
import org.apache.spark.sql.classic.DataFrame
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.autocdc.{Scd2BatchProcessor, ScdType}
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.MetadataBuilder

/**
 * End-to-end tests covering AutoCDC SCD2 key-drift validation: the AutoCDC flow's declared keys
 * are validated against the auxiliary table's recorded keys at flow execution-init time. A change
 * in keys across runs without a full refresh corrupts the merge semantics; validation detects this
 * and fails fast with a structured [[AUTOCDC_INVALID_STATE]] error. The SCD2 analog of
 * [[AutoCdcScd1KeyDriftSuite]].
 *
 * Key-drift validation itself is SCD-type-agnostic (it compares recorded vs declared key
 * (name, dataType) sets), so these mirror the SCD1 cases with SCD2 flows. The tests that
 * pre-create a tampered auxiliary table build an SCD2-shaped aux table (full target row schema
 * plus the deleted-by-batch-id marker) carrying the SCD2 scd-type property.
 *
 * Two deliberate departures from a strict one-to-one mirror keep both suites at fourteen tests:
 * [[AutoCdcScd1KeyDriftSuite]]'s "AutoCDC key drift validation uses pipeline case sensitivity, not
 * session default" has no analog here -- that the validator reads the pipeline's conf rather than
 * the ambient session conf is SCD-type-agnostic and already pinned by the SCD1 suite -- and in its
 * place this suite adds the SCD_TYPE_DRIFT case, which the SCD1 suite structurally cannot cover.
 */
class AutoCdcScd2KeyDriftSuite
    extends ExecutionTest
    with SharedSparkSession
    with AutoCdcGraphExecutionTestMixin {

  import testImplicits._

  /**
   * Properties clause seeding an SCD2 auxiliary table with the scd-type property and the given
   * JSON key-column-names array, so drift validation classifies it as SCD2 and reads its keys.
   */
  private def scd2AuxProps(keyColumnNamesJson: String): String =
    s"TBLPROPERTIES (" +
    s"'${AutoCdcAuxiliaryTable.scdTypePropertyKey}' = '${ScdType.Type2.label}', " +
    s"'${AutoCdcAuxiliaryTable.keyColumnNamesProperty}' = '$keyColumnNamesJson')"

  test("a pipeline execution that adds a key column to an existing AutoCDC flow triggers " +
    "KEY_SCHEMA_DRIFT") {
    // Target table carries both candidate key columns up-front so only the AutoCDC `keys`
    // declaration differs between the two pipelines.
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, region STRING NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )

    // Pipeline #1 declares one key (`id`).
    val stream1 = MemoryStream[(Int, String, Long)]
    stream1.addData((1, "us", 1L))
    runPipeline(buildPipeline("flow_v1", stream1.toDF().toDF("id", "region", "version"), Seq("id")))

    // Pipeline #2 declares two keys (`region` + `id`) - arity drift.
    val stream2 = MemoryStream[(Int, String, Long)]
    stream2.addData((1, "us", 2L))
    val ctx2 = buildPipeline(
      "flow_v2", stream2.toDF().toDF("id", "region", "version"), Seq("region", "id"))

    val ex = intercept[RuntimeException] { runPipeline(ctx2) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        // `region` is nullable here because Scala `String` is a reference type and the
        // [[MemoryStream]] tuple encoder treats reference types as nullable. Only Scala
        // primitives (`Int`, `Long`, ...) yield `NOT NULL` columns.
        "expectedKeySchema" -> "region STRING,id INT NOT NULL",
        "recordedKeySchema" -> "id INT NOT NULL"
      )
    )
  }

  test("a pipeline execution that drops a key column from an existing AutoCDC flow triggers " +
    "KEY_SCHEMA_DRIFT") {
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(region STRING NOT NULL, id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )

    // Pipeline #1 declares two keys [region, id].
    val stream1 = MemoryStream[(String, Int, Long)]
    stream1.addData(("us", 1, 1L))
    runPipeline(buildPipeline(
      "flow_v1", stream1.toDF().toDF("region", "id", "version"), Seq("region", "id")))

    // Pipeline #2 declares only [id] - arity drift.
    val stream2 = MemoryStream[(String, Int, Long)]
    stream2.addData(("us", 1, 2L))
    val ctx2 = buildPipeline("flow_v2", stream2.toDF().toDF("region", "id", "version"), Seq("id"))

    val ex = intercept[RuntimeException] { runPipeline(ctx2) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        "expectedKeySchema" -> "id INT NOT NULL",
        // `region` is nullable here because Scala `String` is a reference type; see the
        // analogous comment in the "adds a key column" test above.
        "recordedKeySchema" -> "region STRING,id INT NOT NULL"
      )
    )
  }

  test("a pipeline execution that swaps a key in an existing AutoCDC flow for a different name " +
    "(same arity) triggers KEY_SCHEMA_DRIFT") {
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, region STRING NOT NULL, country STRING NOT NULL, " +
      s"version BIGINT NOT NULL, $scd2MetadataDdl)"
    )

    // Pipeline #1 declares [id, region].
    val stream1 = MemoryStream[(Int, String, String, Long)]
    stream1.addData((1, "us", "USA", 1L))
    runPipeline(buildPipeline(
      "flow_v1", stream1.toDF().toDF("id", "region", "country", "version"), Seq("id", "region")))

    // Pipeline #2 declares [id, country] - same arity, different key set.
    val stream2 = MemoryStream[(Int, String, String, Long)]
    stream2.addData((1, "us", "USA", 2L))
    val ctx2 = buildPipeline(
      "flow_v2", stream2.toDF().toDF("id", "region", "country", "version"), Seq("id", "country"))

    val ex = intercept[RuntimeException] { runPipeline(ctx2) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        // `country` and `region` are nullable here because Scala `String` is a reference type;
        // see the analogous comment in the "adds a key column" test above.
        "expectedKeySchema" -> "id INT NOT NULL,country STRING",
        "recordedKeySchema" -> "id INT NOT NULL,region STRING"
      )
    )
  }

  test("a pipeline whose recorded aux key dataType differs from the flow's source dataType " +
    "triggers KEY_SCHEMA_DRIFT") {
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )
    // Pre-seed an SCD2-shaped aux table whose recorded key `id` is BIGINT, differing from the
    // flow's INT source key.
    spark.sql(
      s"""CREATE TABLE ${auxTableNameFor("target")} """ +
      s"""(id BIGINT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl, """ +
      s"""${Scd2BatchProcessor.deletedByBatchIdColName} BIGINT) ${scd2AuxProps("[\"id\"]")}"""
    )

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 1L))
    val ctx = buildPipeline("flow", stream.toDF().toDF("id", "version"), Seq("id"))

    val ex = intercept[RuntimeException] { runPipeline(ctx) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        "expectedKeySchema" -> "id INT NOT NULL",
        "recordedKeySchema" -> "id BIGINT NOT NULL"
      )
    )
  }

  test("a composite key reorder ([a,b] -> [b,a]) does NOT trigger drift validation") {
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(a INT NOT NULL, b STRING NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )

    // Pipeline #1 declares keys [a, b]; pipeline #2 declares the same set reversed [b, a]. Drift
    // validation is order-independent, so pipeline #2 must NOT throw.
    val stream1 = MemoryStream[(Int, String, Long)]
    stream1.addData((1, "x", 1L))
    runPipeline(buildPipeline("flow_v1", stream1.toDF().toDF("a", "b", "version"), Seq("a", "b")))

    val stream2 = MemoryStream[(Int, String, Long)]
    stream2.addData((2, "y", 1L))
    runPipeline(buildPipeline("flow_v2", stream2.toDF().toDF("a", "b", "version"), Seq("b", "a")))
  }

  test("a pipeline execution that changes a key column's nullability or metadata in an " +
    "existing AutoCDC flow does NOT trigger drift") {
    // Drift validation compares (name, dataType) pairs as a set; nullability and column metadata
    // are not part of [[DataType]], so they do not gate semantic equivalence.
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )

    // Pipeline #1: source carries `id INT NOT NULL` (Scala primitive `Int`), no metadata.
    val stream1 = MemoryStream[(Int, Long)]
    stream1.addData((1, 1L))
    runPipeline(buildPipeline("flow_v1", stream1.toDF().toDF("id", "version"), Seq("id")))

    // Pipeline #2: source carries `id INT` (nullable, via `Option[Int]`) AND attaches non-empty
    // column metadata. Same name and `dataType` as the recorded key, but every [[StructField]]
    // aspect outside `dataType` differs.
    val stream2 = MemoryStream[(Option[Int], Long)]
    stream2.addData((Some(2), 2L))
    val baseDf = stream2.toDF().toDF("id", "version")
    val md = new MetadataBuilder()
      .putString("description", "primary key")
      .build()
    val sourceDfWithMetadata = baseDf.select(baseDf("id").as("id", md), baseDf("version"))
    runPipeline(buildPipeline("flow_v2", sourceDfWithMetadata, Seq("id")))
  }

  test("a pipeline execution that wraps an existing AutoCDC flow's key in backticks does NOT " +
    "trigger drift") {
    // Backticks are a SQL-parse syntactic device, not part of the identifier itself.
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )

    val stream1 = MemoryStream[(Int, Long)]
    stream1.addData((1, 1L))
    runPipeline(buildPipeline("flow_v1", stream1.toDF().toDF("id", "version"), Seq("id")))

    val stream2 = MemoryStream[(Int, Long)]
    stream2.addData((2, 1L))
    runPipeline(buildPipeline("flow_v2", stream2.toDF().toDF("id", "version"), Seq("`id`")))
  }

  test("a pipeline execution that drops backticks around an existing AutoCDC flow's " +
    "previously-backtick-quoted key does NOT trigger drift") {
    // The reverse direction: drift validation must be backtick-invariant on both the write side
    // (recorded property strips backticks) and the read side (resolver-aware lookup).
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )

    val stream1 = MemoryStream[(Int, Long)]
    stream1.addData((1, 1L))
    runPipeline(buildPipeline("flow_v1", stream1.toDF().toDF("id", "version"), Seq("`id`")))

    val stream2 = MemoryStream[(Int, Long)]
    stream2.addData((2, 1L))
    runPipeline(buildPipeline("flow_v2", stream2.toDF().toDF("id", "version"), Seq("id")))
  }

  test("under spark.sql.caseSensitive = true, an AutoCDC flow whose key differs only in case " +
    "from the recorded key triggers KEY_SCHEMA_DRIFT") {
    // validateNoKeyColumnDrift uses spark.sessionState.conf.resolver, so its behavior on
    // `Id` vs `id` flips with the session conf. Pipeline #1 seeds the aux under the default
    // resolver with recorded key `["id"]`; pipeline #2 runs under the case-sensitive resolver
    // with key `["Id"]`, which is a distinct identifier there, so drift must fire.
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )

    val stream1 = MemoryStream[(Int, Long)]
    stream1.addData((1, 1L))
    runPipeline(buildPipeline("flow_v1", stream1.toDF().toDF("id", "version"), Seq("id")))

    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      val stream2 = MemoryStream[(Int, Long)]
      stream2.addData((1, 2L))
      val ctx2 = buildPipeline("flow_v2", stream2.toDF().toDF("Id", "version"), Seq("Id"))

      val ex = intercept[RuntimeException] { runPipeline(ctx2) }
      checkErrorInPipelineFailure(
        failure = ex,
        condition = "AUTOCDC_INVALID_STATE.KEY_SCHEMA_DRIFT",
        sqlState = Some("42000"),
        parameters = Map(
          "tableName" ->
            fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
          "expectedKeySchema" -> "Id INT NOT NULL",
          "recordedKeySchema" -> "id INT NOT NULL"
        )
      )
    }
  }

  test("under the default (case-insensitive) resolver, an AutoCDC flow whose key differs only " +
    "in case from the recorded key does NOT trigger drift") {
    // Pairs with the case-sensitive test above: under the default resolver the two identifiers
    // are equivalent, so drift validation must accept pipeline #2.
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )

    val stream1 = MemoryStream[(Int, Long)]
    stream1.addData((1, 1L))
    runPipeline(buildPipeline("flow_v1", stream1.toDF().toDF("id", "version"), Seq("id")))

    val stream2 = MemoryStream[(Int, Long)]
    stream2.addData((1, 2L))
    runPipeline(buildPipeline("flow_v2", stream2.toDF().toDF("id", "version"), Seq("Id")))
  }

  test("a pipeline whose aux table is missing the keyColumnNames property fails with " +
    "AUXILIARY_TABLE_PROPERTY_MISSING") {
    // Pre-create the aux table directly without the [[keyColumnNamesProperty]] to simulate
    // corrupt metadata. Validation must surface a structured AUTOCDC_INVALID_STATE error.
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )
    spark.sql(
      s"""CREATE TABLE ${auxTableNameFor("target")} """ +
      s"""(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl, """ +
      s"""${Scd2BatchProcessor.deletedByBatchIdColName} BIGINT) """ +
      s"""TBLPROPERTIES ('${AutoCdcAuxiliaryTable.scdTypePropertyKey}' = """ +
      s"""'${ScdType.Type2.label}')"""
    )

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 1L))
    val ctx = buildPipeline("flow", stream.toDF().toDF("id", "version"), Seq("id"))

    val ex = intercept[RuntimeException] { runPipeline(ctx) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_INVALID_STATE.AUXILIARY_TABLE_PROPERTY_MISSING",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        "propertyName" -> AutoCdcAuxiliaryTable.keyColumnNamesProperty
      )
    )
  }

  test("a pipeline whose aux table has a malformed keyColumnNames property fails with " +
    "AUXILIARY_TABLE_PROPERTY_MALFORMED") {
    // Pre-create the aux table directly with a non-JSON-array property value to simulate corrupt
    // metadata. Validation must surface a structured AUTOCDC_INVALID_STATE error.
    val malformedKeysArray = "not-a-json-array"
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )
    spark.sql(
      s"""CREATE TABLE ${auxTableNameFor("target")} """ +
      s"""(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl, """ +
      s"""${Scd2BatchProcessor.deletedByBatchIdColName} BIGINT) """ +
      scd2AuxProps(malformedKeysArray)
    )

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 1L))
    val ctx = buildPipeline("flow", stream.toDF().toDF("id", "version"), Seq("id"))

    val ex = intercept[RuntimeException] { runPipeline(ctx) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_INVALID_STATE.AUXILIARY_TABLE_PROPERTY_MALFORMED",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        "propertyName" -> AutoCdcAuxiliaryTable.keyColumnNamesProperty,
        "rawValue" -> malformedKeysArray
      )
    )
  }

  test("a pipeline whose aux table records a key absent from its schema fails with " +
    "AUXILIARY_TABLE_KEY_COLUMN_MISSING") {
    // Pre-create the aux table with the [[keyColumnNamesProperty]] pointing at a column that does
    // not exist in the aux schema. Validation must surface a structured AUTOCDC_INVALID_STATE
    // error rather than KEY_SCHEMA_DRIFT.
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )
    spark.sql(
      s"""CREATE TABLE ${auxTableNameFor("target")} """ +
      s"""(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl, """ +
      s"""${Scd2BatchProcessor.deletedByBatchIdColName} BIGINT) ${scd2AuxProps("[\"region\"]")}"""
    )

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 1L))
    val ctx = buildPipeline("flow", stream.toDF().toDF("id", "version"), Seq("id"))

    val ex = intercept[RuntimeException] { runPipeline(ctx) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_INVALID_STATE.AUXILIARY_TABLE_KEY_COLUMN_MISSING",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        "keyColumnName" -> "region",
        "propertyName" -> AutoCdcAuxiliaryTable.keyColumnNamesProperty
      )
    )
  }

  test("a pipeline execution whose recorded SCD type differs from the flow's SCD type triggers " +
    "SCD_TYPE_DRIFT") {
    // SCD_TYPE_DRIFT is reachable end-to-end from DatasetManager (validateNoScdTypeDrift runs
    // right after validateNoKeyColumnDrift when evolving the aux table), but the SCD1 suite
    // structurally cannot cover it, so this SCD2 suite is its home. Pre-create an SCD2-shaped aux
    // table whose recorded scd-type property is Type1, with matching keys so key-drift validation
    // passes and the scd-type check is the one that fires, then run a Type2 flow.
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl)"
    )
    spark.sql(
      s"""CREATE TABLE ${auxTableNameFor("target")} """ +
      s"""(id INT NOT NULL, version BIGINT NOT NULL, $scd2MetadataDdl, """ +
      s"""${Scd2BatchProcessor.deletedByBatchIdColName} BIGINT) """ +
      s"""TBLPROPERTIES (""" +
      s"""'${AutoCdcAuxiliaryTable.scdTypePropertyKey}' = '${ScdType.Type1.label}', """ +
      s"""'${AutoCdcAuxiliaryTable.keyColumnNamesProperty}' = '[\"id\"]')"""
    )

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 1L))
    val ctx = buildPipeline("flow", stream.toDF().toDF("id", "version"), Seq("id"))

    val ex = intercept[RuntimeException] { runPipeline(ctx) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_INVALID_STATE.SCD_TYPE_DRIFT",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        "expectedScdType" -> ScdType.Type2.label,
        "recordedScdType" -> ScdType.Type1.label
      )
    )
  }

  test("SPARK-63486: another nullability in an OBJECT key is not a drift") {
    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val stream = MemoryStream[(Int, Long)]
      // The attribute is nullable in the first run, and NOT NULL in the second.
      Seq(1L -> "nullif(a, 0)", 2L -> "a").foreach { case (version, attribute) =>
        stream.addData((1, version))
        val source = stream.toDF().toDF("a", "version")
          .selectExpr(s"object('a', $attribute) AS o", "version")
        runPipeline(buildPipeline("flow", source, Seq("o")))
        checkAnswer(
          spark.sql(s"SELECT o, version FROM $catalog.$namespace.target"),
          (1L to version).map(v => Row(Row(1), v)))
      }
    }
  }

  /**
   * Build a single-flow SCD2 pipeline targeting `cat.ns1.target` with the given source DF and key
   * column list. Thin wrapper over [[singleAutoCdcFlowPipeline]] since every drift test targets
   * the same `target` table.
   */
  private def buildPipeline(
      flowName: String,
      sourceDf: DataFrame,
      keys: Seq[String]): TestGraphRegistrationContext =
    singleAutoCdcFlowPipeline(
      flowName = flowName,
      target = "target",
      sourceDf = sourceDf,
      keys = keys,
      sequencing = $"version",
      scdType = ScdType.Type2)
}
