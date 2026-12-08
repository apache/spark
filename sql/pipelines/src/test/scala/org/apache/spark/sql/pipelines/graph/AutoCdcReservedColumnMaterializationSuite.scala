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

import java.util.Locale

import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.pipelines.autocdc.{AutoCdcReservedNames, Scd1BatchProcessor}
import org.apache.spark.sql.pipelines.util.SchemaInferenceUtils
import org.apache.spark.sql.pipelines.utils.{ExecutionTest, TestGraphRegistrationContext}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, IntegerType, LongType, MapType, StringType,
  StructType}

/**
 * Materialization-level tests for AUTO CDC's engine-owned reserved metadata column (SPARK-58118).
 *
 * The reserved `__spark_autocdc_metadata` column is engine-owned: a user-declared schema may omit
 * it, and materialization appends the engine-owned shape so the created table matches what the
 * AUTO CDC MERGE writes at runtime. Reserved-column matching goes through the flow's effective
 * case sensitivity -- a pipeline-level `SET spark.sql.caseSensitive` can differ from the session --
 * so these tests inspect the created table's schema rather than only validation.
 */
class AutoCdcReservedColumnMaterializationSuite
    extends ExecutionTest
    with SharedSparkSession
    with AutoCdcGraphExecutionTestMixin {

  import testImplicits._

  /** The engine's SCD1 metadata struct shape: `deleteSequence` / `upsertSequence`, both long. */
  private def scd1MetadataType: StructType = new StructType()
    .add(Scd1BatchProcessor.cdcDeleteSequenceFieldName, LongType)
    .add(Scd1BatchProcessor.cdcUpsertSequenceFieldName, LongType)

  test("materialization appends the engine-owned reserved metadata column when the user " +
    "schema omits it") {
    // A data-only declaration omits the reserved metadata column; materialization appends the
    // engine-owned shape so the created target matches what the AUTO CDC MERGE writes.
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("name", StringType)
      .add("version", LongType, nullable = false)

    val stream = MemoryStream[(Int, String, Long)]
    stream.addData((1, "alice", 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable(
        "target",
        catalog = Some(catalog),
        database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(
        name = "auto_cdc_flow",
        target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "name", "version")),
        keys = Seq("id"),
        sequencing = functions.col("version")))
    }
    runPipeline(ctx)

    val targetSchema = spark.table(s"$catalog.$namespace.target").schema
    assert(
      targetSchema.fieldNames.contains(AutoCdcReservedNames.cdcMetadataColName),
      "target should carry the engine-owned reserved metadata column, got " +
        targetSchema.fieldNames.mkString(", "))
    checkAnswer(
      spark.table(s"$catalog.$namespace.target"),
      Seq(Row(1, "alice", 5L, cdcMeta(None, Some(5L))))
    )
  }

  test("materialization matches the reserved metadata column through the flow's effective case " +
    "sensitivity, not the session's") {
    // Flow sets caseSensitive=false while the session is case-sensitive. A declared upper-case
    // __SPARK_AUTOCDC_METADATA must be recognized as the reserved column under the flow's resolver,
    // leaving exactly one engine-owned column; the session resolver would leave a duplicate.
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
      val declaredSchema = new StructType()
        .add("id", IntegerType, nullable = false)
        .add("version", LongType, nullable = false)
        .add(AutoCdcReservedNames.cdcMetadataColName.toUpperCase(Locale.ROOT), scd1MetadataType)

      val stream = MemoryStream[(Int, Long)]
      stream.addData((1, 5L))
      val ctx = new TestGraphRegistrationContext(
        spark,
        Map(SQLConf.CASE_SENSITIVE.key -> "false")) {
        registerTable(
          "target",
          catalog = Some(catalog),
          database = Some(namespace),
          specifiedSchema = Some(declaredSchema))
        registerFlow(autoCdcFlow(
          name = "auto_cdc_flow",
          target = "target",
          query = dfFlowFunc(stream.toDF().toDF("id", "version")),
          keys = Seq("id"),
          sequencing = functions.col("version")))
      }
      runPipeline(ctx)

      val reserved = spark.table(s"$catalog.$namespace.target").schema.fieldNames
        .filter(_.toLowerCase(Locale.ROOT).startsWith(AutoCdcReservedNames.prefix))
      // Exactly one reserved column, spelled as declared (the engine substitutes only the type).
      assert(reserved.length == 1,
        "expected exactly one engine-owned metadata column, got " + reserved.mkString(", "))
      checkAnswer(
        spark.table(s"$catalog.$namespace.target"),
        Seq(Row(1, 5L, cdcMeta(None, Some(5L))))
      )
    }
  }

  test("materialization keeps a differently-cased user column distinct from the engine's " +
    "reserved column when the flow is case-sensitive") {
    // Reverse: session case-insensitive, flow case-sensitive. The declared upper-case column is
    // distinct from the engine's lower-case one, so both survive; the engine writes only its own.
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val userColName = AutoCdcReservedNames.cdcMetadataColName.toUpperCase(Locale.ROOT)
      val declaredSchema = new StructType()
        .add("id", IntegerType, nullable = false)
        .add("version", LongType, nullable = false)
        .add(userColName, scd1MetadataType)

      val stream = MemoryStream[(Int, Long)]
      stream.addData((1, 5L))
      val ctx = new TestGraphRegistrationContext(
        spark,
        Map(SQLConf.CASE_SENSITIVE.key -> "true")) {
        registerTable(
          "target",
          catalog = Some(catalog),
          database = Some(namespace),
          specifiedSchema = Some(declaredSchema))
        registerFlow(autoCdcFlow(
          name = "auto_cdc_flow",
          target = "target",
          query = dfFlowFunc(stream.toDF().toDF("id", "version")),
          keys = Seq("id"),
          sequencing = functions.col("version")))
      }
      runPipeline(ctx)

      val schema = spark.table(s"$catalog.$namespace.target").schema
      // Both the user column and the engine column survive; case-sensitive analysis keeps them
      // distinct.
      assert(schema.fieldNames.contains(userColName), schema.fieldNames.mkString(", "))
      assert(
        schema.fieldNames.contains(AutoCdcReservedNames.cdcMetadataColName),
        schema.fieldNames.mkString(", "))
      // Read under case-sensitive analysis so the two columns stay distinct; the user's
      // upper-case column is unpopulated (null).
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        checkAnswer(
          spark.table(s"$catalog.$namespace.target"),
          Seq(Row(1, 5L, null, cdcMeta(None, Some(5L))))
        )
      }
    }
  }

  test("a same-graph downstream SELECT * sees the target's materialized schema, including the " +
    "engine-owned reserved column") {
    // The target declares a data-only schema. A same-graph SELECT * must see the schema the
    // target is materialized with (4 columns), not the 3-column declaration.
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("name", StringType)
      .add("version", LongType, nullable = false)
    val stream = MemoryStream[(Int, String, Long)]
    stream.addData((1, "alice", 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "writer", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "name", "version")),
        keys = Seq("id"), sequencing = functions.col("version")))
      registerMaterializedView("enriched", catalog = Some(catalog), database = Some(namespace),
        query = readFlowFunc(s"$catalog.$namespace.target"))
    }
    runPipeline(ctx)

    val targetFields = spark.table(s"$catalog.$namespace.target").schema.fieldNames.toSeq
    val enrichedFields = spark.table(s"$catalog.$namespace.enriched").schema.fieldNames.toSeq
    assert(
      enrichedFields == targetFields,
      s"downstream consumer schema ${enrichedFields.mkString(",")} should match the materialized " +
        s"target schema ${targetFields.mkString(",")}")
    assert(enrichedFields.contains(AutoCdcReservedNames.cdcMetadataColName))
    checkAnswer(
      spark.table(s"$catalog.$namespace.enriched"),
      Seq(Row(1, "alice", 5L, cdcMeta(None, Some(5L))))
    )
  }

  test("the engine-owned reserved column is nullable when the user declares a data-only schema, " +
    "matching the omitted-schema path") {
    // A data-only declaration must yield the same nullable metadata column as the no-declaration
    // path, so toggling a declaration between runs is not a nullability change.
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"), sequencing = functions.col("version")))
    }
    runPipeline(ctx)
    val metaField = spark.table(s"$catalog.$namespace.target")
      .schema(AutoCdcReservedNames.cdcMetadataColName)
    assert(metaField.nullable, "engine-owned reserved metadata column should be nullable")
  }

  test("a data-only declaration on an already-materialized target is stable across an " +
    "incremental re-run") {
    // The second run evolves the existing target rather than creating it. The declared-schema
    // path produces the same engine-owned shape, so the schema must not churn between runs.
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
    def buildCtx(rows: Seq[(Int, Long)]): TestGraphRegistrationContext = {
      val stream = MemoryStream[(Int, Long)]
      stream.addData(rows: _*)
      new TestGraphRegistrationContext(spark) {
        registerTable("target", catalog = Some(catalog), database = Some(namespace),
          specifiedSchema = Some(declaredSchema))
        registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
          query = dfFlowFunc(stream.toDF().toDF("id", "version")),
          keys = Seq("id"), sequencing = functions.col("version")))
      }
    }
    runPipeline(buildCtx(Seq((1, 5L))))
    val schemaAfterRun1 = spark.table(s"$catalog.$namespace.target").schema
    runPipeline(buildCtx(Seq((2, 3L))))
    val schemaAfterRun2 = spark.table(s"$catalog.$namespace.target").schema
    assert(
      schemaAfterRun2 == schemaAfterRun1,
      s"schema changed across incremental runs: $schemaAfterRun1 -> $schemaAfterRun2")
  }

  test("an already-materialized target's reserved-column casing is preserved for a " +
    "case-sensitive downstream SELECT *") {
    // Upgrade path: the target already carries the reserved column upper-cased (allowed under
    // case-insensitive AUTO CDC). The read path must preserve that casing so a case-sensitive
    // downstream SELECT * can resolve the column the target actually has.
    val upperMeta = AutoCdcReservedNames.cdcMetadataColName.toUpperCase(Locale.ROOT)
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, " +
      s"$upperMeta STRUCT<$del:BIGINT,$ups:BIGINT> NOT NULL)")

    val metadataType = new StructType().add(del, LongType).add(ups, LongType)
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
      .add(upperMeta, metadataType, nullable = false)

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"), sequencing = functions.col("version")))
      registerMaterializedView("copy", catalog = Some(catalog), database = Some(namespace),
        sqlConf = Map(SQLConf.CASE_SENSITIVE.key -> "true"),
        query = readFlowFunc(s"$catalog.$namespace.target"))
    }
    runPipeline(ctx)

    val targetFields = spark.table(s"$catalog.$namespace.target").schema.fieldNames.toSeq
    val copyFields = spark.table(s"$catalog.$namespace.copy").schema.fieldNames.toSeq
    assert(targetFields.contains(upperMeta),
      "target should keep the declared upper-case reserved column, got " +
        targetFields.mkString(","))
    assert(copyFields == targetFields,
      s"downstream copy ${copyFields.mkString(",")} should match " +
        s"target ${targetFields.mkString(",")}")
  }

  test("an already-materialized target with an upper-cased reserved column rejects a data-only " +
    "declaration that omits it") {
    // Upgrade path, omitted-declaration case: the existing target has the column upper-cased, but
    // dropping the declaration resolves it to the canonical lower-case name. The drift is rejected
    // up front with an actionable error. Analysis-time reconciliation is not possible: the read
    // path cannot see the existing catalog casing.
    val upperMeta = AutoCdcReservedNames.cdcMetadataColName.toUpperCase(Locale.ROOT)
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, " +
      s"$upperMeta STRUCT<$del:BIGINT,$ups:BIGINT> NOT NULL)")

    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"), sequencing = functions.col("version")))
    }

    val ex = intercept[RuntimeException] { runPipeline(ctx) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_INVALID_STATE.RESERVED_METADATA_COLUMN_CASING_DRIFT",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        "existingColumnName" -> upperMeta,
        "resolvedColumnName" -> AutoCdcReservedNames.cdcMetadataColName
      )
    )
  }

  test("an already-materialized target's reserved-column nested casing is preserved for a " +
    "case-sensitive downstream SELECT *") {
    // Upgrade path at the nested level: the target's reserved nested fields are upper-cased. The
    // read path must preserve that casing for a case-sensitive downstream SELECT *.
    val meta = AutoCdcReservedNames.cdcMetadataColName
    val upperDel = Scd1BatchProcessor.cdcDeleteSequenceFieldName.toUpperCase(Locale.ROOT)
    val upperUps = Scd1BatchProcessor.cdcUpsertSequenceFieldName.toUpperCase(Locale.ROOT)
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, " +
      s"$meta STRUCT<$upperDel:BIGINT,$upperUps:BIGINT> NOT NULL)")

    val metadataType = new StructType().add(upperDel, LongType).add(upperUps, LongType)
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
      .add(meta, metadataType, nullable = false)

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"), sequencing = functions.col("version")))
      registerMaterializedView("copy", catalog = Some(catalog), database = Some(namespace),
        sqlConf = Map(SQLConf.CASE_SENSITIVE.key -> "true"),
        query = readFlowFunc(s"$catalog.$namespace.target"))
    }
    runPipeline(ctx)

    def nestedNames(table: String): Seq[String] =
      spark.table(table).schema(meta).dataType.asInstanceOf[StructType].fieldNames.toSeq
    val targetNested = nestedNames(s"$catalog.$namespace.target")
    val copyNested = nestedNames(s"$catalog.$namespace.copy")
    assert(targetNested == Seq(upperDel, upperUps, Scd1BatchProcessor.versionMapFieldName),
      s"target should keep the declared upper-case nested names and append the engine's version " +
        s"map, got ${targetNested.mkString(",")}")
    assert(copyNested == targetNested,
      s"downstream copy nested ${copyNested.mkString(",")} should match " +
        s"target ${targetNested.mkString(",")}")
  }

  test("an already-materialized target with upper-cased reserved nested fields rejects a " +
    "data-only declaration that omits the metadata column") {
    // Upgrade path, omitted-declaration case at the nested level: the existing nested fields are
    // upper-cased, but dropping the declaration resolves them lower-case. The drift is rejected
    // with the same actionable error as the outer column.
    val meta = AutoCdcReservedNames.cdcMetadataColName
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    val upperDel = del.toUpperCase(Locale.ROOT)
    val upperUps = Scd1BatchProcessor.cdcUpsertSequenceFieldName.toUpperCase(Locale.ROOT)
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, " +
      s"$meta STRUCT<$upperDel:BIGINT,$upperUps:BIGINT> NOT NULL)")

    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"), sequencing = functions.col("version")))
    }

    val ex = intercept[RuntimeException] { runPipeline(ctx) }
    checkErrorInPipelineFailure(
      failure = ex,
      condition = "AUTOCDC_INVALID_STATE.RESERVED_METADATA_COLUMN_CASING_DRIFT",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        "existingColumnName" -> s"$meta.$upperDel",
        "resolvedColumnName" -> s"$meta.$del"
      )
    )
  }

  test("a declared reserved column's array-of-struct nested casing is preserved for a " +
    "case-sensitive downstream SELECT *") {
    // A SEQUENCE BY type can be ARRAY<STRUCT<...>>. Reconciliation must preserve a declared
    // nested-field spelling through the array element so a case-sensitive downstream SELECT * can
    // resolve it. A fresh declared schema alone exercises this (no existing target needed).
    val meta = AutoCdcReservedNames.cdcMetadataColName
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    val upperOrdinal = "ORDINAL"
    val seqType = ArrayType(new StructType().add(upperOrdinal, LongType))
    val metadataType = new StructType().add(del, seqType).add(ups, seqType)
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType)
      .add(meta, metadataType)

    val stream = MemoryStream[(Int, Option[Long])]
    stream.addData((1, Some(5L)))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"),
        sequencing = functions.array(functions.struct(functions.col("version").as("ordinal")))))
      registerMaterializedView("copy", catalog = Some(catalog), database = Some(namespace),
        sqlConf = Map(SQLConf.CASE_SENSITIVE.key -> "true"),
        query = readFlowFunc(s"$catalog.$namespace.target"))
    }
    runPipeline(ctx)

    def seqElemNames(table: String, seqField: String): Seq[String] = {
      val metaType = spark.table(table).schema(meta).dataType.asInstanceOf[StructType]
      metaType(seqField).dataType.asInstanceOf[ArrayType]
        .elementType.asInstanceOf[StructType].fieldNames.toSeq
    }
    for (seqField <- Seq(del, ups)) {
      val target = seqElemNames(s"$catalog.$namespace.target", seqField)
      val copy = seqElemNames(s"$catalog.$namespace.copy", seqField)
      assert(target == Seq(upperOrdinal),
        s"target $seqField element should keep declared $upperOrdinal, got ${target.mkString(",")}")
      assert(copy == target,
        s"downstream $seqField ${copy.mkString(",")} != target ${target.mkString(",")}")
    }
  }

  test("materialization preserves a user COMMENT on a declared reserved metadata column") {
    // A declared reserved column may carry a COMMENT. Reconciliation keeps the declared field's
    // metadata (substituting only the engine type/nullability), so the comment must survive.
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
      .add(AutoCdcReservedNames.cdcMetadataColName, scd1MetadataType, nullable = true,
        "cdc bookkeeping")

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable(
        "target",
        catalog = Some(catalog),
        database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(
        name = "auto_cdc_flow",
        target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"),
        sequencing = functions.col("version")))
    }
    runPipeline(ctx)

    val metaField = spark.table(s"$catalog.$namespace.target").schema
      .find(_.name == AutoCdcReservedNames.cdcMetadataColName).get
    assert(metaField.getComment().contains("cdc bookkeeping"),
      "the declared COMMENT on the reserved metadata column should survive materialization, got " +
        metaField.getComment())
  }

  test("materialization appends engine nested fields a declared reserved column omits") {
    // A declared reserved column may list only some of the engine's nested fields; reconciliation
    // appends the omitted ones so the target carries the full engine-owned struct.
    val partialMetadata = new StructType()
      .add(Scd1BatchProcessor.cdcUpsertSequenceFieldName, LongType)
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
      .add(AutoCdcReservedNames.cdcMetadataColName, partialMetadata)

    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable(
        "target",
        catalog = Some(catalog),
        database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(
        name = "auto_cdc_flow",
        target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"),
        sequencing = functions.col("version")))
    }
    runPipeline(ctx)

    val metaStruct = spark.table(s"$catalog.$namespace.target").schema
      .find(_.name == AutoCdcReservedNames.cdcMetadataColName).get
      .dataType.asInstanceOf[StructType]
    // Reconciliation normalizes every reserved struct to the engine's field order, not the
    // declaration's. This pins the ordering at the metadata level (SPARK-58118).
    assert(
      metaStruct.fieldNames.toSeq == Seq(
        Scd1BatchProcessor.cdcDeleteSequenceFieldName,
        Scd1BatchProcessor.cdcUpsertSequenceFieldName,
        Scd1BatchProcessor.versionMapFieldName),
      "materialization should append the omitted engine nested fields in the engine's order, got " +
        metaStruct.fieldNames.mkString(", "))
  }

  test("a partial declaration of a struct sequencing field keeps the engine's nested field order") {
    // When SEQUENCE BY yields a struct, SCD1 compares the sequencing struct positionally (ordering
    // is name-blind). A partial or reordered declaration must still materialize in the engine's
    // field order, or the stored struct mis-pairs against the engine-ordered microbatch
    // (SPARK-58118).
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    // The engine's sequencing struct is STRUCT<major, minor>; the declaration lists only `minor`.
    val partialUpsert = new StructType().add("minor", LongType)
    val metadataType = new StructType().add(ups, partialUpsert)
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("major", LongType)
      .add("minor", LongType)
      .add(AutoCdcReservedNames.cdcMetadataColName, metadataType)

    // Nullable sequencing fields: the engine makes the reserved sequencing struct nullable
    // throughout (`asNullable`), so non-null source fields would fail the merge's nullability cast.
    val stream = MemoryStream[(Int, Option[Long], Option[Long])]
    stream.addData((1, Some(2L), Some(9L)))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "major", "minor")),
        keys = Seq("id"),
        sequencing = functions.struct(functions.col("major"), functions.col("minor"))))
    }
    runPipeline(ctx)

    val metaStruct = spark.table(s"$catalog.$namespace.target").schema
      .find(_.name == AutoCdcReservedNames.cdcMetadataColName).get
      .dataType.asInstanceOf[StructType]
    def seqFieldNames(seqField: String): Seq[String] =
      metaStruct(seqField).dataType.asInstanceOf[StructType].fieldNames.toSeq
    // The partially-declared upsertSequence is the negative control: declared order would make it
    // <minor, major>, which mis-pairs positionally against the engine's <major, minor> microbatch.
    assert(seqFieldNames(ups) == Seq("major", "minor"),
      s"upsertSequence should keep the engine order [major, minor], got " +
        seqFieldNames(ups).mkString(","))
    // The fully-omitted deleteSequence is appended canonically; it must carry the engine order too.
    assert(seqFieldNames(del) == Seq("major", "minor"),
      s"deleteSequence should keep the engine order [major, minor], got " +
        seqFieldNames(del).mkString(","))
  }

  test("a reordered full declaration of a struct sequencing field is normalized to engine order") {
    // The declaration lists both sequencing sub-fields swapped. Reconciliation must still emit the
    // engine's order, since SCD1 compares positionally (SPARK-58118).
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    // Engine sequencing struct is STRUCT<major, minor>; declared swapped as <minor, major>.
    val reorderedUpsert = new StructType().add("minor", LongType).add("major", LongType)
    val metadataType = new StructType().add(ups, reorderedUpsert)
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("major", LongType)
      .add("minor", LongType)
      .add(AutoCdcReservedNames.cdcMetadataColName, metadataType)

    val stream = MemoryStream[(Int, Option[Long], Option[Long])]
    stream.addData((1, Some(2L), Some(9L)))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "major", "minor")),
        keys = Seq("id"),
        sequencing = functions.struct(functions.col("major"), functions.col("minor"))))
    }
    runPipeline(ctx)

    val seqStruct = spark.table(s"$catalog.$namespace.target").schema
      .find(_.name == AutoCdcReservedNames.cdcMetadataColName).get
      .dataType.asInstanceOf[StructType](ups).dataType.asInstanceOf[StructType]
    assert(seqStruct.fieldNames.toSeq == Seq("major", "minor"),
      s"a swapped declaration should still materialize engine order [major, minor], got " +
        seqStruct.fieldNames.mkString(","))
  }

  test("a partial declaration of an array-of-struct sequencing field keeps the engine's element " +
    "field order") {
    // SEQUENCE BY can yield ARRAY<STRUCT<...>>, compared element-wise and positionally.
    // Reconciliation recurses through the array and must keep the engine's element field order
    // (SPARK-58118).
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    // Engine element struct is STRUCT<major, minor>; the declaration lists only `minor`.
    val partialElem = new StructType().add("minor", LongType)
    val metadataType = new StructType().add(ups, ArrayType(partialElem))
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("major", LongType)
      .add("minor", LongType)
      .add(AutoCdcReservedNames.cdcMetadataColName, metadataType)

    val stream = MemoryStream[(Int, Option[Long], Option[Long])]
    stream.addData((1, Some(2L), Some(9L)))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "major", "minor")),
        keys = Seq("id"),
        sequencing = functions.array(
          functions.struct(functions.col("major"), functions.col("minor")))))
    }
    runPipeline(ctx)

    val metaStruct = spark.table(s"$catalog.$namespace.target").schema
      .find(_.name == AutoCdcReservedNames.cdcMetadataColName).get
      .dataType.asInstanceOf[StructType]
    def elemFieldNames(seqField: String): Seq[String] =
      metaStruct(seqField).dataType.asInstanceOf[ArrayType]
        .elementType.asInstanceOf[StructType].fieldNames.toSeq
    // The partially-declared upsertSequence element is the negative control: declared order would
    // make it <minor, major>.
    assert(elemFieldNames(ups) == Seq("major", "minor"),
      s"upsertSequence element should keep the engine order [major, minor], got " +
        elemFieldNames(ups).mkString(","))
    assert(elemFieldNames(del) == Seq("major", "minor"),
      s"deleteSequence element should keep the engine order [major, minor], got " +
        elemFieldNames(del).mkString(","))
  }

  test("a declared COMMENT on a nested reserved sequencing field survives the engine-order " +
    "rebuild") {
    // A declaration may carry a COMMENT on a NESTED sequencing field. The engine-order rebuild
    // must keep that comment (rebuilding from the engine side instead of the declared field is the
    // nested-metadata-drop hazard). The declaration lists only `minor` with a comment, so this also
    // exercises the engine-order append of `major` (SPARK-58118).
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    val partialUpsert = new StructType()
      .add("minor", LongType, nullable = true, "minor tiebreak")
    val metadataType = new StructType().add(ups, partialUpsert)
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("major", LongType)
      .add("minor", LongType)
      .add(AutoCdcReservedNames.cdcMetadataColName, metadataType)

    val stream = MemoryStream[(Int, Option[Long], Option[Long])]
    stream.addData((1, Some(2L), Some(9L)))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "major", "minor")),
        keys = Seq("id"),
        sequencing = functions.struct(functions.col("major"), functions.col("minor"))))
    }
    runPipeline(ctx)

    val seqStruct = spark.table(s"$catalog.$namespace.target").schema
      .find(_.name == AutoCdcReservedNames.cdcMetadataColName).get
      .dataType.asInstanceOf[StructType](ups).dataType.asInstanceOf[StructType]
    // Order is still normalized to the engine's [major, minor]...
    assert(seqStruct.fieldNames.toSeq == Seq("major", "minor"),
      s"nested sequencing struct should keep engine order [major, minor], got " +
        seqStruct.fieldNames.mkString(","))
    // ...and the declared COMMENT on the nested `minor` field survives the rebuild. A rebuild from
    // the engine field would drop it -- the negative control for nested-metadata preservation.
    assert(seqStruct("minor").getComment().contains("minor tiebreak"),
      "the declared COMMENT on the nested sequencing field should survive the engine-order" +
        " rebuild, got " + seqStruct("minor").getComment())
  }

  test("a partial struct-sequencing declaration supports an incremental re-run and keeps the " +
    "newer row") {
    // SPARK-58118 end-to-end across two runs, upsertSequence declared partially (only `minor`). A
    // single MemoryStream is shared across both runs so run 2's older event merges as a genuine
    // second microbatch against the row run 1 persisted; a fresh stream per run would re-consume
    // offset 0 and merge nothing, so the assertion would pass vacuously. The engine-order
    // STRUCT<major, minor> lets run 2's older (9, 100) lose to the persisted (10, 1); the old
    // declared-first order would record STRUCT<minor, major> and fail SEQUENCING_TYPE_DRIFT -- the
    // negative control.
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    val partialUpsert = new StructType().add("minor", LongType)
    val metadataType = new StructType().add(ups, partialUpsert)
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("payload", StringType)
      .add("major", LongType)
      .add("minor", LongType)
      .add(AutoCdcReservedNames.cdcMetadataColName, metadataType)

    val stream = MemoryStream[(Int, String, Option[Long], Option[Long])]
    def buildCtx(): TestGraphRegistrationContext = {
      new TestGraphRegistrationContext(spark) {
        registerTable("target", catalog = Some(catalog), database = Some(namespace),
          specifiedSchema = Some(declaredSchema))
        registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
          query = dfFlowFunc(stream.toDF().toDF("id", "payload", "major", "minor")),
          keys = Seq("id"),
          sequencing = functions.struct(functions.col("major"), functions.col("minor"))))
      }
    }

    // Run 1 writes the newer row: a higher major is newer.
    stream.addData((1, "newer", Some(10L), Some(1L)))
    runPipeline(buildCtx())
    // Run 2 delivers the older event (major 9 < 10) as a second microbatch on the shared stream; it
    // is merged against the persisted newer row and must not overwrite it.
    stream.addData((1, "older", Some(9L), Some(100L)))
    runPipeline(buildCtx())

    checkAnswer(
      spark.table(s"$catalog.$namespace.target").select("id", "payload"),
      Seq(Row(1, "newer")))
  }

  test("a same-graph downstream reader surfaces a case-duplicate reserved declaration as a " +
    "user-facing error, not an internal error") {
    // Two case-differing reserved columns that both resolve to the single engine-owned column
    // under case-insensitive analysis must surface as the user-facing
    // AUTOCDC_INVALID_RESERVED_SCHEMA.DUPLICATE_COLUMN, not an opaque internal error. The
    // downstream reader forces the read path during analysis, where it is caught (SPARK-58118).
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val meta = AutoCdcReservedNames.cdcMetadataColName
      val upperMeta = meta.toUpperCase(Locale.ROOT)
      val declaredSchema = new StructType()
        .add("id", IntegerType, nullable = false)
        .add("version", LongType, nullable = false)
        .add(meta, scd1MetadataType)
        .add(upperMeta, scd1MetadataType)

      val stream = MemoryStream[(Int, Long)]
      stream.addData((1, 5L))
      val ctx = new TestGraphRegistrationContext(spark) {
        registerTable("target", catalog = Some(catalog), database = Some(namespace),
          specifiedSchema = Some(declaredSchema))
        registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
          query = dfFlowFunc(stream.toDF().toDF("id", "version")),
          keys = Seq("id"), sequencing = functions.col("version")))
        registerMaterializedView("copy", catalog = Some(catalog), database = Some(namespace),
          query = readFlowFunc(s"$catalog.$namespace.target"))
      }

      val ex = intercept[RuntimeException] { runPipeline(ctx) }
      checkErrorInPipelineFailure(
        failure = ex,
        condition = "AUTOCDC_INVALID_RESERVED_SCHEMA.DUPLICATE_COLUMN",
        parameters = Map(
          "tableName" ->
            fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
          "columnNames" -> s"`$meta`, `$upperMeta`",
          "engineColumnName" -> meta))
    }
  }

  test("SPARK-58118: a consumer-only refresh is rejected when an excluded target's reserved " +
    "column casing drifts from the canonical name") {
    // Selective-refresh variant: the user refreshes ONLY the downstream case-sensitive SELECT *
    // and leaves the target out of the run, so the target's own casing-drift guard never fires.
    // The drift against the excluded upper-cased target must still be rejected up front.
    val upperMeta = AutoCdcReservedNames.cdcMetadataColName.toUpperCase(Locale.ROOT)
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, " +
      s"$upperMeta STRUCT<$del: BIGINT, $ups: BIGINT> NOT NULL)")

    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"), sequencing = functions.col("version")))
      registerMaterializedView("copy", catalog = Some(catalog), database = Some(namespace),
        sqlConf = Map(SQLConf.CASE_SENSITIVE.key -> "true"),
        query = readFlowFunc(s"$catalog.$namespace.target"))
    }
    val updateCtx = TestPipelineUpdateContext(
      spark = spark,
      unresolvedGraph = ctx.toDataflowGraph,
      storageRoot = storageRoot,
      refreshTables = SomeTables(Set(
        fullyQualifiedIdentifier("copy", Some(catalog), Some(namespace))))
    )
    updateCtx.pipelineExecution.runPipeline()
    updateCtx.pipelineExecution.awaitCompletion()
    val errors = updateCtx.eventBuffer.getEvents.flatMap(_.error)
    assert(
      errors.nonEmpty,
      "expected the consumer-only refresh to be rejected with a reserved-column casing drift " +
        "error, but the run reported no error")
    val failure = new RuntimeException("pipeline run failed")
    errors.foreach(failure.addSuppressed)
    checkErrorInPipelineFailure(
      failure = failure,
      condition = "AUTOCDC_INVALID_STATE.RESERVED_METADATA_COLUMN_CASING_DRIFT",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        "existingColumnName" -> upperMeta,
        "resolvedColumnName" -> AutoCdcReservedNames.cdcMetadataColName))
  }

  test("SPARK-58118: a persisted-view consumer is rejected when an excluded target's reserved " +
    "column casing drifts from the canonical name") {
    // Same drift, but the downstream reader is a PERSISTED VIEW, which republishes on every run
    // regardless of the refresh selection. The drift must be rejected even though the view is not
    // in the refresh set.
    val upperMeta = AutoCdcReservedNames.cdcMetadataColName.toUpperCase(Locale.ROOT)
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    spark.sql(
      s"CREATE TABLE $catalog.$namespace.target " +
      s"(id INT NOT NULL, version BIGINT NOT NULL, " +
      s"$upperMeta STRUCT<$del: BIGINT, $ups: BIGINT> NOT NULL)")

    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
    val stream = MemoryStream[(Int, Long)]
    stream.addData((1, 5L))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"), sequencing = functions.col("version")))
      registerPersistedView("copy", catalog = Some(catalog), database = Some(namespace),
        sqlConf = Map(SQLConf.CASE_SENSITIVE.key -> "true"),
        query = readFlowFunc(s"$catalog.$namespace.target"))
    }
    // Refresh nothing: the target table is excluded, while the persisted view still republishes.
    val updateCtx = TestPipelineUpdateContext(
      spark = spark,
      unresolvedGraph = ctx.toDataflowGraph,
      storageRoot = storageRoot,
      refreshTables = NoTables)
    updateCtx.pipelineExecution.runPipeline()
    updateCtx.pipelineExecution.awaitCompletion()
    val errors = updateCtx.eventBuffer.getEvents.flatMap(_.error)
    assert(
      errors.nonEmpty,
      "expected the persisted-view consumer of a drifted excluded target to be rejected, but the " +
        "run reported no error")
    val failure = new RuntimeException("pipeline run failed")
    errors.foreach(failure.addSuppressed)
    checkErrorInPipelineFailure(
      failure = failure,
      condition = "AUTOCDC_INVALID_STATE.RESERVED_METADATA_COLUMN_CASING_DRIFT",
      sqlState = Some("42000"),
      parameters = Map(
        "tableName" ->
          fullyQualifiedIdentifier("target", Some(catalog), Some(namespace)).unquotedString,
        "existingColumnName" -> upperMeta,
        "resolvedColumnName" -> AutoCdcReservedNames.cdcMetadataColName))
  }

  test("SPARK-58118: reconciling an unchanged declared reserved column does not force a nested " +
    "NOT NULL sequencing field nullable, so an existing target evolves without an unsupported " +
    "nested-array schema change") {
    // Reconciling an unchanged declaration must not relax a declared NOT NULL nested sequencing
    // field to a blanket asNullable: a nullability change beneath two array levels is an
    // unsupported nested-complex-type evolution. The reconciled nullability must follow the
    // engine's actual inference (here, non-null).
    val meta = AutoCdcReservedNames.cdcMetadataColName
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    val resolver = SchemaInferenceUtils.resolverFor(caseSensitive = false)

    // ARRAY<ARRAY<STRUCT<ordinal: BIGINT NOT NULL>>>, element and leaf non-null, as a `coalesce`d
    // nested sequencing expression infers it.
    val leaf = new StructType().add("ordinal", LongType, nullable = false)
    val seqType = ArrayType(ArrayType(leaf, containsNull = false), containsNull = false)
    val metaType = new StructType()
      .add(del, seqType, nullable = false)
      .add(ups, seqType, nullable = false)

    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
      .add(meta, metaType, nullable = false)
    // The flow infers the same engine-owned shape, with the non-null nested sequencing field the
    // `coalesce`d expression produces.
    val flowInferredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
      .add(meta, metaType, nullable = false)

    val reconciled =
      AutoCdcReservedNames.appendEngineOwnedReservedFields(
        declaredSchema, flowInferredSchema, resolver)

    def leafOrdinalNullable(schema: StructType): Boolean = {
      val m = schema(meta).dataType.asInstanceOf[StructType]
      val outer = m(ups).dataType.asInstanceOf[ArrayType]
      val inner = outer.elementType.asInstanceOf[ArrayType]
      inner.elementType.asInstanceOf[StructType]("ordinal").nullable
    }
    assert(
      !leafOrdinalNullable(reconciled),
      "reconciliation must preserve the declared NOT NULL nested sequencing field, but it was " +
        "forced nullable")

    // With the nested nullability preserved, diffing the persisted schema against the reconciled
    // one must not raise the unsupported nested-array evolution.
    SchemaInferenceUtils.diffSchemas(currentSchema = declaredSchema, targetSchema = reconciled)
  }

  test("SPARK-58118: reconciliation preserves a declared nested field's spelling inside the SCD1 " +
    "__VERSION_MAP value, so a case-sensitive same-graph reader resolves it") {
    // For a struct SEQUENCE BY the SCD1 metadata carries __VERSION_MAP: MAP<STRING, STRUCT<...>>.
    // Reconciliation must descend the map value and keep a declared case-only spelling, or a
    // case-sensitive same-graph SELECT * cannot resolve the field (SPARK-58118).
    val resolver = SchemaInferenceUtils.resolverFor(caseSensitive = false)
    val meta = AutoCdcReservedNames.cdcMetadataColName
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    val vm = Scd1BatchProcessor.versionMapFieldName
    // Engine shape for a struct SEQUENCE BY: sequencing type STRUCT<ordinal>.
    val engineSeq = new StructType().add("ordinal", LongType)
    val engineMeta = new StructType()
      .add(del, engineSeq)
      .add(ups, engineSeq)
      .add(vm, MapType(StringType, engineSeq, valueContainsNull = true))
    val flowInferredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType)
      .add(meta, engineMeta)
    // The declaration spells the map value field ORDINAL (upper) under case-insensitive analysis.
    val declaredSeq = new StructType().add("ORDINAL", LongType)
    val declaredMeta = new StructType()
      .add(del, engineSeq)
      .add(ups, engineSeq)
      .add(vm, MapType(StringType, declaredSeq, valueContainsNull = true))
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType)
      .add(meta, declaredMeta)

    val reconciled =
      AutoCdcReservedNames.appendEngineOwnedReservedFields(declaredSchema, flowInferredSchema,
        resolver)
    val reconciledVmValue = reconciled(meta).dataType.asInstanceOf[StructType](vm).dataType
      .asInstanceOf[MapType].valueType.asInstanceOf[StructType]
    assert(reconciledVmValue.fieldNames.toSeq == Seq("ORDINAL"),
      s"reconciliation should keep the declared __VERSION_MAP value spelling ORDINAL, got " +
        reconciledVmValue.fieldNames.mkString(","))
  }

  test("SPARK-58118: reservedFieldCasingDrifts detects a case-only change inside the SCD1 " +
    "__VERSION_MAP value struct") {
    // The casing-drift guard must descend the __VERSION_MAP value struct: a case-only change there
    // (persisted ORDINAL vs this run's ordinal) must be reported, matching diffSchemas' recursion
    // through map key/value, so the drift is caught up front rather than at execution
    // (SPARK-58118).
    val resolver = SchemaInferenceUtils.resolverFor(caseSensitive = false)
    val meta = AutoCdcReservedNames.cdcMetadataColName
    val vm = Scd1BatchProcessor.versionMapFieldName
    def metaWith(ordinalName: String): StructType = {
      val valueStruct = new StructType().add(ordinalName, LongType)
      new StructType().add(vm, MapType(StringType, valueStruct, valueContainsNull = true))
    }
    val existing = new StructType().add("id", IntegerType).add(meta, metaWith("ORDINAL"))
    val desired = new StructType().add("id", IntegerType).add(meta, metaWith("ordinal"))

    val drifts = AutoCdcReservedNames.reservedFieldCasingDrifts(existing, desired, resolver)
    assert(drifts.nonEmpty,
      "a case-only change inside the __VERSION_MAP value struct must be reported as a drift")
    assert(drifts.exists { case (existingName, _) =>
      existingName.contains("value") && existingName.endsWith("ORDINAL") },
      s"the drift path should descend through the map value, got ${drifts.mkString(", ")}")
  }

  test("SPARK-58118: a partial declaration appends an omitted engine nested field fully " +
    "nullable, matching the omitted-whole-column path so dropping the declaration later " +
    "evolves cleanly") {
    // An omitted engine nested field must be appended fully nullable (asNullable), matching the
    // omitted-whole-column path, so later dropping the declaration does not relax nullability
    // beneath a nested array or map -- an unsupported nested-complex-type evolution (SPARK-58118).
    val resolver = SchemaInferenceUtils.resolverFor(caseSensitive = false)
    val meta = AutoCdcReservedNames.cdcMetadataColName
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    val vm = Scd1BatchProcessor.versionMapFieldName

    // Engine shape: a sequencing type ARRAY<ARRAY<STRUCT<ordinal: BIGINT NOT NULL>>>, non-null
    // element and leaf (as a coalesce'd nested sequencing expression infers it), and the SCD1
    // __VERSION_MAP carrying the same type as its value.
    val notNullLeaf = new StructType().add("ordinal", LongType, nullable = false)
    val seqType = ArrayType(ArrayType(notNullLeaf, containsNull = false), containsNull = false)
    val engineMeta = new StructType()
      .add(del, seqType, nullable = false)
      .add(ups, seqType, nullable = false)
      .add(vm, MapType(StringType, seqType, valueContainsNull = true))
    val flowInferredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
      .add(meta, engineMeta, nullable = false)

    def leafOrdinalNullable(schema: StructType, seqField: String): Boolean = {
      val m = schema(meta).dataType.asInstanceOf[StructType]
      val outer = m(seqField).dataType.asInstanceOf[ArrayType]
      val inner = outer.elementType.asInstanceOf[ArrayType]
      inner.elementType.asInstanceOf[StructType]("ordinal").nullable
    }
    // Guard against a vacuous pass: the engine really infers the omitted field's leaf as NOT NULL.
    assert(!leafOrdinalNullable(flowInferredSchema, ups),
      "the engine-inferred upsertSequence leaf should be NOT NULL for this test to be meaningful")

    // A partial declaration listing only deleteSequence (declared with the engine's nullable shape
    // so the declared field itself does not churn), omitting upsertSequence and __VERSION_MAP.
    val nullableLeaf = new StructType().add("ordinal", LongType, nullable = true)
    val nullableSeqType =
      ArrayType(ArrayType(nullableLeaf, containsNull = true), containsNull = true)
    val partialMeta = new StructType().add(del, nullableSeqType)
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
      .add(meta, partialMeta, nullable = false)

    val partial =
      AutoCdcReservedNames.appendEngineOwnedReservedFields(declaredSchema, flowInferredSchema,
        resolver)
    // Dropping the declaration entirely: the whole metadata column is appended via asNullable.
    val dataOnly = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType, nullable = false)
    val fullyOmitted =
      AutoCdcReservedNames.appendEngineOwnedReservedFields(dataOnly, flowInferredSchema, resolver)

    // The omitted-then-appended upsertSequence must match the omitted-whole-column shape.
    val partialUps = partial(meta).dataType.asInstanceOf[StructType](ups)
    val omittedUps = fullyOmitted(meta).dataType.asInstanceOf[StructType](ups)
    assert(partialUps == omittedUps,
      s"an omitted appended field must match the omitted-whole-column shape; partial=$partialUps " +
        s"omitted=$omittedUps")
    // Evolving the partial-declaration target to the dropped-declaration shape must not raise the
    // unsupported nested-array change.
    SchemaInferenceUtils.diffSchemas(currentSchema = partial, targetSchema = fullyOmitted)
  }

  test("SPARK-58118: a declared __VERSION_MAP value's nested casing is preserved for a " +
    "case-sensitive downstream SELECT *") {
    // End-to-end companion to the unit-level reconcile test, through the map container. A declared
    // __VERSION_MAP value field ORDINAL must be carried by both the materialized target and a
    // case-sensitive downstream reader, or the reader cannot resolve it.
    val meta = AutoCdcReservedNames.cdcMetadataColName
    val del = Scd1BatchProcessor.cdcDeleteSequenceFieldName
    val ups = Scd1BatchProcessor.cdcUpsertSequenceFieldName
    val vm = Scd1BatchProcessor.versionMapFieldName
    // Engine sequencing struct is STRUCT<ordinal>; declare del/ups in the engine's spelling and
    // only the __VERSION_MAP value field upper-cased, so this isolates the map-value reconcile.
    val engineSeq = new StructType().add("ordinal", LongType)
    val declaredVmValue = new StructType().add("ORDINAL", LongType)
    val metadataType = new StructType()
      .add(del, engineSeq)
      .add(ups, engineSeq)
      .add(vm, MapType(StringType, declaredVmValue, valueContainsNull = true))
    val declaredSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("version", LongType)
      .add(meta, metadataType)

    val stream = MemoryStream[(Int, Option[Long])]
    stream.addData((1, Some(5L)))
    val ctx = new TestGraphRegistrationContext(spark) {
      registerTable("target", catalog = Some(catalog), database = Some(namespace),
        specifiedSchema = Some(declaredSchema))
      registerFlow(autoCdcFlow(name = "auto_cdc_flow", target = "target",
        query = dfFlowFunc(stream.toDF().toDF("id", "version")),
        keys = Seq("id"),
        sequencing = functions.struct(functions.col("version").as("ordinal"))))
      registerMaterializedView("copy", catalog = Some(catalog), database = Some(namespace),
        sqlConf = Map(SQLConf.CASE_SENSITIVE.key -> "true"),
        query = readFlowFunc(s"$catalog.$namespace.target"))
    }
    runPipeline(ctx)

    def vmValueNames(table: String): Seq[String] = {
      val metaType = spark.table(table).schema(meta).dataType.asInstanceOf[StructType]
      val vmValue = metaType(vm).dataType.asInstanceOf[MapType].valueType
      vmValue.asInstanceOf[StructType].fieldNames.toSeq
    }
    val target = vmValueNames(s"$catalog.$namespace.target")
    val copy = vmValueNames(s"$catalog.$namespace.copy")
    assert(target == Seq("ORDINAL"),
      s"target __VERSION_MAP value should keep declared ORDINAL, got ${target.mkString(",")}")
    assert(copy == target,
      s"downstream __VERSION_MAP value ${copy.mkString(",")} != target ${target.mkString(",")}")
  }
}
