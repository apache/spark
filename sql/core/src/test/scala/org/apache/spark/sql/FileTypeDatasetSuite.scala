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

package org.apache.spark.sql

import scala.beans.BeanProperty
import scala.jdk.CollectionConverters._

import org.apache.spark.{SparkConf, SparkRuntimeException}
import org.apache.spark.sql.connector.catalog.InMemoryCatalog
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

case class FileRecord(id: Int, file: FileRef, files: Seq[FileRef])

class FileBean extends Serializable {
  @BeanProperty var id: Int = _
  @BeanProperty var file: FileRef = _
}

/**
 * Tests for FILE values in Datasets and DataFrames: the FileRef encoder, Row.getFile and the
 * paths a FILE value takes through the engine.
 */
class FileTypeDatasetSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)

  private val f1 = new FileRef("s3://bucket/dir/doc.pdf", 10L, 2048L, "application/pdf", "MD5:abc")
  private val f2 = new FileRef("/data/b.txt", null, null, null, null)

  test("a Dataset of FileRef") {
    val ds = Seq(f1, f2, null).toDS()
    assert(ds.schema === new StructType().add("value", FileType(), nullable = true))
    assert(ds.collect().toSeq === Seq(f1, f2, null))
    assert(ds.map(f => if (f == null) null else f.uri).collect().toSeq ===
      Seq(f1.uri, f2.uri, null))
  }

  test("a Dataset of a case class with FileRef fields") {
    val records = Seq(FileRecord(1, f1, Seq(f2)), FileRecord(2, null, Seq(f1, null)))
    val ds = records.toDS()
    assert(ds.schema("file").dataType === FileType())
    assert(ds.collect().toSeq === records)
    assert(ds.filter($"id" === 2).collect().toSeq === records.tail)
    val rows = ds.select($"file", $"files").collect()
    assert(rows.map(_.getFile(0)).toSeq === Seq(f1, null))
    assert(rows.map(_.getSeq[FileRef](1)).toSeq === Seq(Seq(f2), Seq(f1, null)))
  }

  test("a DataFrame with a FILE EXTERNAL column, read back as FileRef") {
    val schema = new StructType().add("id", IntegerType).add("f", FileType.external)
    val df = spark.createDataFrame(Seq(Row(1, f1), Row(2, f2), Row(3, null)).asJava, schema)
    assert(df.schema === schema)
    checkAnswer(df, Seq(Row(1, f1), Row(2, f2), Row(3, null)))
    assert(df.collect().map(_.getFile(1)).toSeq === Seq(f1, f2, null))
    assert(df.select($"f").as[FileRef].collect().toSeq === Seq(f1, f2, null))
  }

  test("show renders a FILE value as its canonical JSON") {
    val df = Seq(FileRecord(1, f2, Seq(f2))).toDF()
    // Test sessions generate code for every expression, so the last setting is the only one
    // that evaluates the display expression interpretively.
    Seq(
      Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "true"),
      Seq(SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false"),
      Seq(
        SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> "false",
        SQLConf.CODEGEN_FACTORY_MODE.key -> "NO_CODEGEN")).foreach { confs =>
      withSQLConf(confs: _*) {
        val shown = df.showString(1, truncate = 0)
        assert(shown.contains("""|1  |{"uri":"/data/b.txt"}|[{"uri":"/data/b.txt"}]|"""), shown)
      }
    }
  }

  test("a FILE literal is named and explained by its JSON form") {
    val df = spark.range(1).select(functions.typedLit(f2))
    assert(df.columns.toSeq === Seq("""FILE {"uri":"/data/b.txt"}"""))
    assert(df.collect().map(_.getFile(0)).toSeq === Seq(f2))
  }

  test("aggregates that hash a FILE value fail at analysis, also over null values") {
    val df = Seq(FileRecord(1, f1, Nil), FileRecord(2, f2, Nil)).toDF().repartition(2)
    val nulls = Seq(FileRecord(1, null, Nil), FileRecord(2, null, Nil)).toDF().repartition(2)
    Seq("approx_count_distinct(file)", "count(DISTINCT file)").foreach { agg =>
      Seq(df, nulls).foreach { input =>
        val e = intercept[AnalysisException](input.selectExpr(agg).collect())
        assert(e.getCondition === "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE", s"$agg: $e")
      }
    }
  }

  test("a FILE casts to STRING by reading the file") {
    // A directory that does not exist on any host, so that the result does not depend on one.
    val missing = new FileRef("file:///no/such/dir/b.txt", null, null, null, null)
    val df = Seq(FileRecord(1, missing, Seq(missing))).toDF()
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
        // FileTypeContentSuite reads files that exist.
        checkError(
          exception = intercept[SparkRuntimeException](df.selectExpr("CAST(file AS STRING)")
            .collect()),
          condition = "LOAD_FILE_ERROR.FILE_NOT_EXISTS",
          sqlState = Some("22KD1"),
          parameters = Map("path" -> missing.uri))
        checkAnswer(df.selectExpr("TRY_CAST(file AS STRING)"), Row(null))
      }
    }
  }

  test("a FILE nested in another type casts to STRING by reading the file") {
    // A directory that does not exist on any host, so that the result does not depend on one.
    val missing = new FileRef("file:///no/such/dir/b.txt", null, null, null, null)
    val df = Seq(FileRecord(1, missing, Seq(missing))).toDF()
    Seq("true", "false").foreach { ansi =>
      withSQLConf(
          SQLConf.ANSI_ENABLED.key -> ansi,
          SQLConf.LEGACY_COMPLEX_TYPES_TO_STRING.key -> "false") {
        // FileTypeContentSuite reads files that exist.
        Seq("files", "named_struct('f', file)").foreach { expr =>
          checkError(
            exception = intercept[SparkRuntimeException](
              df.selectExpr(s"CAST($expr AS STRING)").collect()),
            condition = "LOAD_FILE_ERROR.FILE_NOT_EXISTS",
            sqlState = Some("22KD1"),
            parameters = Map("path" -> missing.uri))
        }
        checkAnswer(
          df.selectExpr("TRY_CAST(files AS STRING)", "TRY_CAST(named_struct('f', file) AS STRING)"),
          Row("[null]", "{null}"))
        // A nested FILE still casts to no other type than FILE, BINARY and STRING.
        val cast = "CAST(files AS ARRAY<INT>)"
        checkError(
          exception = intercept[AnalysisException](df.selectExpr(cast).collect()),
          condition = "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
          parameters = Map(
            "sqlExpr" -> "\"files\"",
            "srcType" -> "\"ARRAY<FILE>\"",
            "targetType" -> "\"ARRAY<INT>\""),
          context = ExpectedContext(fragment = cast, start = 0, stop = cast.length - 1))
      }
    }
  }

  test("nested FILE casts respect nullability added by an outer join") {
    val files = Seq(FileRecord(1, f1, Nil)).toDF().select($"id", $"file")
    val right = files.select($"id", org.apache.spark.sql.functions.struct($"file").as("s"))
    assert(!right.schema("s").nullable)
    val ids = Seq(2).toDF("id")
    val joined = ids.join(right, ids("id") === right("id"), "left_outer")
    val source = right("s")

    Seq("true" -> "CODEGEN_ONLY", "false" -> "NO_CODEGEN").foreach {
      case (codegen, factory) =>
        withSQLConf(
            SQLConf.FILE_TYPE_ENABLED.key -> "true",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> codegen,
            SQLConf.CODEGEN_FACTORY_MODE.key -> factory) {
          val casts = joined.select(
            source.cast("string"), source.cast("struct<file: string>"))
          checkAnswer(casts, Row(null, null))
          checkAnswer(
            joined.filter(source.cast("struct<file: string>").isNull).select(ids("id")), Row(2))
        }
    }
  }

  test("a FILE value of any mode is written to a FILE EXTERNAL column") {
    val records = Seq(FileRecord(1, f1, Seq(f2)), FileRecord(2, null, Seq(null)))
    val expected = Seq(Row(1, f1, Seq(f2), Row(f1)), Row(2, null, Seq(null), Row(null)))
    val query = records.toDS()
      .selectExpr("id", "file AS f", "files AS fs", "named_struct('g', file) AS s")
    // Data source V2 tables do not allow the LEGACY policy, and FileTypeOpsSuite covers its cast.
    Seq("ANSI", "STRICT").foreach { policy =>
      withSQLConf(SQLConf.STORE_ASSIGNMENT_POLICY.key -> policy) {
        withTable("testcat.t") {
          sql("CREATE TABLE testcat.t " +
            "(id INT, f FILE EXTERNAL, fs ARRAY<FILE EXTERNAL>, s STRUCT<g: FILE EXTERNAL>)")
          val schema = spark.table("testcat.t").schema
          query.writeTo("testcat.t").append()
          withTempView("v") {
            query.createOrReplaceTempView("v")
            sql("INSERT INTO testcat.t SELECT * FROM v")
          }
          assert(spark.table("testcat.t").schema === schema, policy)
          checkAnswer(spark.table("testcat.t"), expected ++ expected)
        }
      }
    }
    // An explicit cast does not turn a FILE of unknown mode into a FILE EXTERNAL.
    checkError(
      exception = intercept[AnalysisException](query.selectExpr("CAST(f AS FILE EXTERNAL)")),
      condition = "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
      sqlState = Some("42K09"),
      parameters = Map(
        "sqlExpr" -> "\"CAST(f AS FILE EXTERNAL)\"",
        "srcType" -> "\"FILE\"",
        "targetType" -> "\"FILE EXTERNAL\""),
      queryContext = Array(ExpectedContext("CAST(f AS FILE EXTERNAL)", 0, 23)))
  }

  test("the fields of a FILE are accessed by name") {
    val records = Seq(FileRecord(1, f1, Seq(f2)), FileRecord(2, f2, Nil), FileRecord(3, null, Nil))
    withTempView("v") {
      records.toDS()
        .selectExpr("id", "file", "files", "named_struct('g', file) AS s",
          "map('k', file) AS m")
        .createOrReplaceTempView("v")
      Seq("true", "false").foreach { pruning =>
        withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> pruning) {
          val fields = sql(
            "SELECT id, file.uri, file.offset, file.size, file.content_type, file.checksum " +
              "FROM v")
          assert(fields.schema === new StructType()
            .add("id", IntegerType, nullable = false)
            .add("uri", StringType)
            .add("offset", LongType)
            .add("size", LongType)
            .add("content_type", StringType)
            .add("checksum", StringType))
          // An absent field, such as the offset of f2, is NULL.
          checkAnswer(fields, Seq(
            Row(1, f1.uri, 10L, 2048L, "application/pdf", "MD5:abc"),
            Row(2, f2.uri, null, null, null, null),
            Row(3, null, null, null, null, null)))
          checkAnswer(
            sql("SELECT id, file.URI, s.g.uri, m['k'].size, get(files, 0).uri FROM v"),
            Seq(Row(1, f1.uri, f1.uri, 2048L, f2.uri), Row(2, f2.uri, f2.uri, null, null),
              Row(3, null, null, null, null)))
          checkAnswer(
            sql("SELECT id FROM v WHERE file.uri = 's3://bucket/dir/doc.pdf'"), Row(1))
          checkAnswer(
            sql("SELECT file.uri FROM v WHERE id > 1 ORDER BY id LIMIT 1"), Row(f2.uri))
          checkAnswer(records.toDF().select($"file.uri", $"file".getField("size")),
            Seq(Row(f1.uri, 2048L), Row(f2.uri, null), Row(null, null)))
        }
      }
      // The inline field is internal.
      checkError(
        exception = intercept[AnalysisException](sql("SELECT file.inline FROM v")),
        condition = "FIELD_NOT_FOUND",
        sqlState = Some("42704"),
        parameters = Map(
          "fieldName" -> "`inline`",
          "fields" -> "`uri`, `offset`, `size`, `content_type`, `checksum`"),
        context = ExpectedContext(fragment = "file.inline", start = 7, stop = 17))
    }
  }

  test("the fields of a FILE column of a table are accessed by name") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, f FILE EXTERNAL)")
      Seq(FileRecord(1, f1, Nil), FileRecord(2, f2, Nil)).toDS()
        .selectExpr("id", "file AS f").writeTo("testcat.t").append()
      checkAnswer(sql("SELECT id, f.uri, f.size FROM testcat.t WHERE f.offset IS NULL"),
        Row(2, f2.uri, null))
    }
  }

  test("a struct of the FILE fields casts to a FILE") {
    val struct = "named_struct('uri', 's3://bucket/dir/doc.pdf', 'offset', 10L, " +
      "'size', 2048, 'content_type', 'application/pdf', 'checksum', 'MD5:abc')"
    Seq("true", "false").foreach { ansi =>
      withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi, SQLConf.CASE_SENSITIVE.key -> "false") {
        val df = sql(s"SELECT CAST($struct AS FILE) AS f")
        assert(df.schema("f").dataType === FileType())
        checkAnswer(df, Row(f1))
        checkAnswer(sql(s"SELECT CAST($struct AS FILE).uri"), Row(f1.uri))
        // The fields other than uri may be NULL, and the names are matched case-insensitively.
        checkAnswer(
          sql("SELECT CAST(named_struct('URI', '/data/b.txt', 'offset', NULL, 'size', NULL, " +
            "'content_type', NULL, 'checksum', NULL) AS FILE)"),
          Row(f2))
        checkAnswer(sql(s"SELECT CAST(array($struct, NULL) AS ARRAY<FILE>)"),
          Row(Seq(f1, null)))
        // A NULL uri is an error, and TRY_CAST returns NULL for it.
        val nullUri = "named_struct('uri', CAST(NULL AS STRING), 'offset', 1L, 'size', 2L, " +
          "'content_type', 'a', 'checksum', 'b')"
        checkAnswer(sql(s"SELECT TRY_CAST($nullUri AS FILE)"), Row(null))
        checkError(
          exception = intercept[SparkRuntimeException](
            sql(s"SELECT CAST($nullUri AS FILE)").collect()),
          condition = "CAST_TO_FILE_TYPE.NULL_URI",
          sqlState = "22023",
          parameters = Map("sourceType" ->
            ("\"STRUCT<uri: STRING, offset: BIGINT NOT NULL, size: BIGINT NOT NULL, " +
              "content_type: STRING NOT NULL, checksum: STRING NOT NULL>\"")))
        // A struct without exactly the public fields, in their order, does not cast.
        val reordered = "named_struct('size', 1L, 'uri', 'a', 'offset', 1L, " +
          "'content_type', 'c', 'checksum', 'd')"
        val withInline = "named_struct('uri', 'a', 'offset', 1L, 'size', 1L, " +
          "'content_type', 'c', 'checksum', 'd', 'inline', X'01')"
        val notNullFields = "content_type: STRING NOT NULL, checksum: STRING NOT NULL"
        Seq(
          ("named_struct('uri', 'a')", "named_struct(uri, a)", "STRUCT<uri: STRING NOT NULL>"),
          (reordered,
            "named_struct(size, 1, uri, a, offset, 1, content_type, c, checksum, d)",
            "STRUCT<size: BIGINT NOT NULL, uri: STRING NOT NULL, " +
              s"offset: BIGINT NOT NULL, $notNullFields>"),
          (withInline,
            "named_struct(uri, a, offset, 1, size, 1, content_type, c, checksum, d, " +
              "inline, X'01')",
            "STRUCT<uri: STRING NOT NULL, offset: BIGINT NOT NULL, " +
              s"size: BIGINT NOT NULL, $notNullFields, inline: BINARY NOT NULL>")
        ).foreach { case (source, sourceSql, sourceType) =>
          checkError(
            exception = intercept[AnalysisException](sql(s"SELECT CAST($source AS FILE)")),
            condition = "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
            sqlState = Some("42K09"),
            parameters = Map(
              "sqlExpr" -> ("\"CAST(" + sourceSql + " AS FILE)\""),
              "srcType" -> ("\"" + sourceType + "\""),
              "targetType" -> "\"FILE\""),
            queryContext = Array(ExpectedContext(s"CAST($source AS FILE)", 7,
              s"CAST($source AS FILE)".length + 6)))
        }
        // An explicit cast does not produce a FILE EXTERNAL.
        checkError(
          exception = intercept[AnalysisException](sql(s"SELECT CAST($struct AS FILE EXTERNAL)")),
          condition = "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
          sqlState = Some("42K09"),
          parameters = Map(
            "sqlExpr" -> ("\"CAST(named_struct(uri, s3://bucket/dir/doc.pdf, offset, 10, size, " +
              "2048, content_type, application/pdf, checksum, MD5:abc) AS FILE EXTERNAL)\""),
            "srcType" -> ("\"STRUCT<uri: STRING NOT NULL, offset: BIGINT NOT NULL, " +
              "size: INT NOT NULL, content_type: STRING NOT NULL, checksum: STRING NOT NULL>\""),
            "targetType" -> "\"FILE EXTERNAL\""),
          queryContext = Array(ExpectedContext(s"CAST($struct AS FILE EXTERNAL)", 7,
            s"CAST($struct AS FILE EXTERNAL)".length + 6)))
      }
    }
  }

  test("a variant object casts to a FILE") {
    val json = """{"uri":"s3://bucket/dir/doc.pdf","offset":10,"size":2048,""" +
      """"content_type":"application/pdf","checksum":"MD5:abc","inline":"AQI=","x":1}"""
    checkAnswer(sql(s"SELECT CAST(parse_json('$json') AS FILE)"), Row(f1))
    checkAnswer(sql(s"SELECT variant_get(parse_json('$json'), '$$', 'file')"), Row(f1))
    checkAnswer(sql(s"SELECT variant_get(parse_json('$json'), '$$', 'file').size"), Row(2048L))
    checkAnswer(
      sql("""SELECT variant_get(parse_json('[{"uri":"/data/b.txt"},null]'), """ +
        "'$', 'array<file>') AS value").selectExpr("value[0]"),
      Row(f2))
    checkAnswer(sql("""SELECT try_variant_get(parse_json('{"size":1}'), '$', 'file')"""),
      Row(null))
    checkAnswer(sql("""SELECT TRY_CAST(parse_json('{"uri":"a","URI":"b"}') AS FILE)"""),
      Row(null))
    checkError(
      exception = intercept[SparkRuntimeException](
        sql("""SELECT CAST(parse_json('{"uri":"a","URI":"b"}') AS FILE)""").collect()),
      condition = "CAST_TO_FILE_TYPE.DUPLICATE_FIELD",
      sqlState = "22023",
      parameters = Map("sourceType" -> "\"VARIANT\"", "fieldName" -> "`uri`"))
  }

  test("a struct cast to a FILE is written to a FILE EXTERNAL column") {
    withTable("testcat.t") {
      sql("CREATE TABLE testcat.t (id INT, f FILE EXTERNAL)")
      sql("INSERT INTO testcat.t SELECT 1, CAST(named_struct('uri', '/data/b.txt', " +
        "'offset', NULL, 'size', NULL, 'content_type', NULL, 'checksum', NULL) AS FILE)")
      sql("""INSERT INTO testcat.t SELECT 2, CAST(parse_json('{"uri":"/data/b.txt"}') AS FILE)""")
      checkAnswer(spark.table("testcat.t"), Seq(Row(1, f2), Row(2, f2)))
    }
  }

  test("a bean with a FileRef property") {
    val bean = new FileBean
    bean.setId(1)
    bean.setFile(f1)
    val ds = spark.createDataset(Seq(bean))(Encoders.bean(classOf[FileBean]))
    assert(ds.schema("file").dataType === FileType())
    val back = ds.collect().head
    assert(back.getId() === 1)
    assert(back.getFile() === f1)
  }

  test("a cached DataFrame with FILE columns") {
    val df = Seq(FileRecord(1, f1, Seq(f2)), FileRecord(2, null, Nil)).toDF()
    val cached = df.cache()
    try {
      checkAnswer(cached, Seq(Row(1, f1, Seq(f2)), Row(2, null, Nil)))
    } finally {
      cached.unpersist()
    }
  }

  test("lambdas that read a FILE field keep the FILE whole under nested schema pruning") {
    withTable("testcat.docs") {
      sql("CREATE TABLE testcat.docs (id INT, docs ARRAY<STRUCT<name: STRING, f: FILE EXTERNAL>>)")
      sql("INSERT INTO testcat.docs SELECT 1, array(named_struct('name', 'a', 'f', " +
        "CAST(named_struct('uri', 's3://bucket/a.txt', 'offset', CAST(NULL AS BIGINT), " +
        "'size', 5L, 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) " +
        "AS FILE)))")
      val queries = Seq(
        "SELECT docs, transform(docs, d -> d.f.uri) FROM testcat.docs",
        "SELECT docs, exists(docs, d -> d.f.uri LIKE 's3://%') FROM testcat.docs",
        "SELECT docs, forall(docs, d -> d.f.uri LIKE 's3://%') FROM testcat.docs",
        "SELECT transform(docs, d -> d.f.uri), docs[0].f.uri FROM testcat.docs",
        "SELECT transform(docs, d -> d.f.uri) FROM testcat.docs WHERE size(docs) > 0",
        "SELECT transform(docs, d -> d.f.uri) FROM testcat.docs WHERE docs IS NOT NULL",
        "SELECT filter(docs, d -> d.f.uri LIKE 's3://%')[0].f FROM testcat.docs",
        "SELECT transform(docs, d -> named_struct('u', d.f.uri, 'g', d.f)) FROM testcat.docs",
        "SELECT transform(docs, d -> d.f.size), docs[0].name FROM testcat.docs")
      queries.foreach { query =>
        val expected = withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false") {
          sql(query).collect().toSeq
        }
        withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
          checkAnswer(sql(query), expected)
        }
      }
      // The FILE is read whole, with its mode, while the other fields of the element are pruned.
      withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
        val plan = sql("SELECT transform(docs, d -> d.f.uri) FROM testcat.docs")
          .queryExecution.optimizedPlan
        val scanned = plan.collect { case s: DataSourceV2ScanRelation => s.schema }
        assert(scanned == Seq(StructType(Seq(StructField("docs",
          ArrayType(StructType(Seq(StructField("f", FileType.external)))))))), plan)
      }
    }
  }

  test("a FILE field read in an exploded struct prunes the scan to the FILE") {
    withTable("testcat.docs") {
      sql("CREATE TABLE testcat.docs (id INT, " +
        "docs ARRAY<STRUCT<name: STRING, f: FILE EXTERNAL, payload: BINARY>>)")
      sql("INSERT INTO testcat.docs SELECT 1, array(named_struct('name', 'a', 'f', " +
        "CAST(named_struct('uri', 's3://bucket/a.txt', 'offset', CAST(NULL AS BIGINT), " +
        "'size', 5L, 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) " +
        "AS FILE), 'payload', X'01'))")
      val queries = Seq(
        "SELECT d.f.uri FROM testcat.docs LATERAL VIEW explode(docs) e AS d",
        "SELECT d.f.uri, d.f.size FROM testcat.docs LATERAL VIEW explode(docs) e AS d",
        "SELECT d.f FROM testcat.docs LATERAL VIEW explode(docs) e AS d",
        "SELECT id, d.f.uri FROM testcat.docs LATERAL VIEW explode(docs) e AS d",
        "SELECT d.f.uri, d.name FROM testcat.docs LATERAL VIEW explode(docs) e AS d")
      queries.foreach { query =>
        // Both settings are off for the baseline, so that its explode takes `docs` whole.
        val expected = withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false",
            SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "false") {
          sql(query).collect().toSeq
        }
        withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
          checkAnswer(sql(query), expected)
        }
      }
      // The FILE is read whole, with its mode, while the other fields of the element are pruned.
      withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
        val fileOnly = Some(StructType(Seq(StructField("docs",
          ArrayType(StructType(Seq(StructField("f", FileType.external))))))))
        Seq("SELECT d.f.uri FROM testcat.docs LATERAL VIEW explode(docs) e AS d",
          "SELECT d.f.uri, d.f.size FROM testcat.docs LATERAL VIEW explode(docs) e AS d",
          "SELECT d.f FROM testcat.docs LATERAL VIEW explode(docs) e AS d").foreach { query =>
          val plan = sql(query).queryExecution.optimizedPlan
          assert(plan.collectFirst { case s: DataSourceV2ScanRelation => s.schema } == fileOnly,
            plan)
        }
      }
    }
  }


  test("FILE reads of an exploded struct that differ in letter case return the FILE fields") {
    withTable("testcat.docs") {
      sql("CREATE TABLE testcat.docs (id INT, " +
        "docs ARRAY<STRUCT<name: STRING, f: FILE EXTERNAL, payload: BINARY>>, " +
        "nested ARRAY<STRUCT<name: STRING, s: STRUCT<f: FILE EXTERNAL, x: INT>, n: INT>>)")
      // The offset is non-NULL, so that a read of the wrong field shows in the rows.
      val file = "CAST(named_struct('uri', 's3://bucket/a.txt', 'offset', 7L, 'size', 5L, " +
        "'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE)"
      sql("INSERT INTO testcat.docs SELECT 1, " +
        s"array(named_struct('name', 'a', 'f', $file, 'payload', X'01')), " +
        s"array(named_struct('name', 'a', 's', named_struct('f', $file, 'x', 3), 'n', 4))")
      val cases = Seq(
        "SELECT d.f, d.F.uri FROM testcat.docs LATERAL VIEW explode(docs) e AS d" ->
          "s3://bucket/a.txt",
        "SELECT d.F, d.f.uri FROM testcat.docs LATERAL VIEW explode(docs) e AS d" ->
          "s3://bucket/a.txt",
        "SELECT p, d.f, d.F.uri FROM testcat.docs LATERAL VIEW posexplode(docs) e AS p, d" ->
          "s3://bucket/a.txt",
        "SELECT d.s.f, d.S.f.uri FROM testcat.docs LATERAL VIEW explode(nested) e AS d" ->
          "s3://bucket/a.txt",
        "SELECT d.s, d.S.f.uri FROM testcat.docs LATERAL VIEW explode(nested) e AS d" ->
          "s3://bucket/a.txt")
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        cases.foreach { case (query, uri) =>
          val expected = withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false",
              SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "false") {
            sql(query).collect().toSeq
          }
          // The explicit rows hold the URI, and an unpushed plan agrees with them.
          assert(expected.map(_.toSeq.last) == Seq(uri), query)
          withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
            checkAnswer(sql(query), expected)
          }
        }
      }
      // A plain struct field read whole and through a differently cased path.
      withTable("testcat.plain") {
        sql("CREATE TABLE testcat.plain (docs ARRAY<STRUCT<s: STRUCT<x: INT, y: INT>, " +
          "name: STRING, n: INT>>)")
        sql("INSERT INTO testcat.plain SELECT array(named_struct(" +
          "'s', named_struct('x', 3, 'y', 4), 'name', 'a', 'n', 5))")
        withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
          checkAnswer(
            sql("SELECT d.s, d.S.x FROM testcat.plain LATERAL VIEW explode(docs) e AS d"),
            Row(Row(3, 4), 3))
        }
      }
    }
  }

  test("a lookup keyed by the pushed field of an exploded struct returns the looked up value") {
    withTable("testcat.docs") {
      sql("CREATE TABLE testcat.docs (docs ARRAY<STRUCT<f: FILE EXTERNAL, " +
        "m: MAP<STRING, STRUCT<x: INT, y: INT>>, a: ARRAY<STRUCT<x: INT, y: INT>>, " +
        "k: INT, n: INT>>)")
      // The offset is NULL, so that a read of the FILE in place of the map shows as NULL.
      val file = "CAST(named_struct('uri', 's3://bucket/a.txt', 'offset', CAST(NULL AS BIGINT), " +
        "'size', 1L, 'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) " +
        "AS FILE)"
      sql("INSERT INTO testcat.docs SELECT array(named_struct('f', " + file + ", " +
        "'m', map('s3://bucket/a.txt', named_struct('x', 11, 'y', 12)), " +
        "'a', array(named_struct('x', 21, 'y', 22), named_struct('x', 23, 'y', 24)), " +
        "'k', 1, 'n', 5))")
      val cases = Seq(
        "SELECT d.f.uri, d.m[d.f.uri].x FROM testcat.docs LATERAL VIEW explode(docs) e AS d" ->
          Row("s3://bucket/a.txt", 11),
        "SELECT p, d.f.uri, d.m[d.f.uri].x FROM testcat.docs " +
          "LATERAL VIEW posexplode(docs) e AS p, d" -> Row(0, "s3://bucket/a.txt", 11),
        "SELECT d.f.size, d.a[d.f.size].x FROM testcat.docs LATERAL VIEW explode(docs) e AS d" ->
          Row(1L, 23),
        // No FILE: the same mismatch existed for any pushed field.
        "SELECT d.k, d.m['s3://bucket/a.txt'].x, d.a[d.k].y FROM testcat.docs " +
          "LATERAL VIEW explode(docs) e AS d" -> Row(1, 11, 24))
      cases.foreach { case (query, row) =>
        val baseline = withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false",
            SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "false") {
          sql(query).collect().toSeq
        }
        assert(baseline == Seq(row), query)
        withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
          checkAnswer(sql(query), Seq(row))
        }
      }
    }
  }

  test("a FILE read through an array lookup of an exploded struct returns the FILE field") {
    withTable("testcat.docs") {
      sql("CREATE TABLE testcat.docs (docs ARRAY<STRUCT<files: ARRAY<FILE EXTERNAL>, " +
        "payload: BINARY>>)")
      def file(uri: String, size: Long): String =
        s"CAST(named_struct('uri', '$uri', 'offset', CAST(NULL AS BIGINT), 'size', ${size}L, " +
          "'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE)"
      sql("INSERT INTO testcat.docs SELECT array(named_struct('files', array(" +
        file("s3://bucket/a.txt", 5) + ", " + file("s3://bucket/b.txt", 6) + "), " +
        "'payload', X'01'))")
      val cases = Seq(
        "SELECT d.files[0].uri FROM testcat.docs LATERAL VIEW explode(docs) e AS d" ->
          Row("s3://bucket/a.txt"),
        "SELECT d.files[1].size FROM testcat.docs LATERAL VIEW explode(docs) e AS d" ->
          Row(6L),
        "SELECT element_at(d.files, 2).uri FROM testcat.docs LATERAL VIEW explode(docs) e AS d" ->
          Row("s3://bucket/b.txt"),
        "SELECT p, d.files[0].uri FROM testcat.docs LATERAL VIEW posexplode(docs) e AS p, d" ->
          Row(0, "s3://bucket/a.txt"),
        "SELECT p, element_at(d.files, p + 1).uri FROM testcat.docs " +
          "LATERAL VIEW posexplode(docs) e AS p, d" -> Row(0, "s3://bucket/a.txt"))
      cases.foreach { case (query, row) =>
        val baseline = withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false",
            SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "false") {
          sql(query).collect().toSeq
        }
        assert(baseline == Seq(row), query)
        withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
          val df = sql(query)
          checkAnswer(df, Seq(row))
          // The field that holds the FILE is pushed into the generator, so the scan reads
          // only that field of the element.
          val plan = df.queryExecution.optimizedPlan
          val scanned = plan.collect { case s: DataSourceV2ScanRelation => s.schema }
          val filesOnly = StructType(Seq(StructField("docs",
            ArrayType(StructType(Seq(StructField("files", ArrayType(FileType.external))))))))
          assert(scanned == Seq(filesOnly), plan)
        }
      }
    }
  }

  test("a FILE lookup with an outside index prunes the exploded struct") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      withTable("testcat.docs") {
        sql("CREATE TABLE testcat.docs (idx INT, docs ARRAY<STRUCT<" +
          "files: ARRAY<FILE EXTERNAL>, payload: BINARY>>)")
        def file(uri: String): String =
          s"CAST(named_struct('uri', '$uri', 'offset', CAST(NULL AS BIGINT), 'size', 5L, " +
            "'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE)"
        val files = s"array(${file("s3://bucket/a.txt")}, ${file("s3://bucket/b.txt")})"
        sql(s"INSERT INTO testcat.docs SELECT 1, array(named_struct('files', $files, " +
          "'payload', X'01'))")
        sql(s"INSERT INTO testcat.docs SELECT 2, array(named_struct('files', $files, " +
          "'payload', X'02'))")
        val query = "SELECT element_at(d.files, idx).uri FROM testcat.docs " +
          "LATERAL VIEW explode(docs) e AS d"
        val expected = Seq(Row("s3://bucket/a.txt"), Row("s3://bucket/b.txt"))
        val baseline = withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false",
            SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "false") {
          sql(query).collect().toSeq
        }
        assert(baseline.size == expected.size && baseline.toSet == expected.toSet)
        withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
            SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "true") {
          val df = sql(query)
          checkAnswer(df, baseline)
          val plan = df.queryExecution.optimizedPlan
          val scanned = plan.collect { case s: DataSourceV2ScanRelation => s.schema }
          val filesOnly = StructType(Seq(
            StructField("idx", IntegerType),
            StructField("docs", ArrayType(StructType(Seq(
              StructField("files", ArrayType(FileType.external))))))))
          assert(scanned == Seq(filesOnly), plan)
        }
      }
    }
  }

  test("a FILE read with an outside fallback prunes the exploded struct") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
      withTable("testcat.docs") {
        sql("CREATE TABLE testcat.docs (fb FILE EXTERNAL, " +
          "docs ARRAY<STRUCT<f: FILE EXTERNAL, payload: BINARY>>)")
        def file(uri: String): String =
          s"CAST(named_struct('uri', '$uri', 'offset', CAST(NULL AS BIGINT), 'size', 5L, " +
            "'content_type', CAST(NULL AS STRING), 'checksum', CAST(NULL AS STRING)) AS FILE)"
        // The second element holds a NULL FILE, so its row takes the outside fallback.
        sql(s"INSERT INTO testcat.docs SELECT ${file("s3://bucket/fb.txt")}, array(" +
          s"named_struct('f', ${file("s3://bucket/a.txt")}, 'payload', X'01'), " +
          "named_struct('f', CAST(NULL AS FILE), 'payload', X'02'))")
        val cases = Seq(
          "SELECT coalesce(d.f, fb).uri FROM testcat.docs LATERAL VIEW explode(docs) e AS d" ->
            Seq(Row("s3://bucket/a.txt"), Row("s3://bucket/fb.txt")),
          "SELECT p, coalesce(d.f, fb).uri FROM testcat.docs " +
            "LATERAL VIEW posexplode(docs) e AS p, d" ->
            Seq(Row(0, "s3://bucket/a.txt"), Row(1, "s3://bucket/fb.txt")))
        cases.foreach { case (query, expected) =>
          val baseline = withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false",
              SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "false") {
            sql(query).collect().toSeq
          }
          assert(baseline == expected, query)
          withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
              SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "true") {
            val df = sql(query)
            checkAnswer(df, baseline)
            val plan = df.queryExecution.optimizedPlan
            val scanned = plan.collect { case s: DataSourceV2ScanRelation => s.schema }
            val fileOnly = StructType(Seq(
              StructField("fb", FileType.external),
              StructField("docs", ArrayType(StructType(Seq(
                StructField("f", FileType.external)))))))
            assert(scanned == Seq(fileOnly), plan)
          }
        }
      }
    }
  }

  test("a TRY cast to FILE that renders a DOUBLE does not infer filters that drop rows") {
    withTable("t") {
      // A table rather than a local relation, so that the filters are not folded away.
      sql("CREATE TABLE t (a DOUBLE, b DOUBLE) USING parquet")
      sql("INSERT INTO t VALUES (-0.0D, 0.0D)")
      // a = b holds, and the uri of a renders as '-0.0'; the same cast of b would render '0.0'.
      checkAnswer(
        sql("SELECT a, b FROM t WHERE a = b AND TRY_CAST(named_struct('uri', a, 'offset', 1L, " +
          "'size', 1L, 'content_type', 'c', 'checksum', 'd') AS FILE).uri = '-0.0'"),
        Row(-0.0D, 0.0D))
    }
  }

  test("a cast from VARIANT does not put a FILE into a slot that is not nullable") {
    Seq(
      "CAST(parse_json('{\"g\": 1}') AS STRUCT<f: FILE NOT NULL>)" ->
        "parse_json({\"g\": 1})",
      "TRY_CAST(parse_json('{\"f\": {\"size\": 1}}') AS STRUCT<f: FILE NOT NULL>)" ->
        "parse_json({\"f\": {\"size\": 1}})"
    ).foreach { case (expr, childSql) =>
      checkError(
        exception = intercept[AnalysisException](sql(s"SELECT $expr").collect()),
        condition = "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
        sqlState = Some("42K09"),
        parameters = Map(
          "sqlExpr" -> ("\"" + childSql + "\""),
          "srcType" -> "\"VARIANT\"",
          "targetType" -> "\"STRUCT<f: FILE NOT NULL>\""),
        queryContext = Array(ExpectedContext(expr, 7, expr.length + 6)))
    }
    checkAnswer(sql("SELECT CAST(parse_json('{\"g\": 1}') AS STRUCT<f: FILE>).f"), Row(null))
  }

  test("a cast does not build a map with FILE keys") {
    val struct = "named_struct('uri', 'a', 'offset', 1L, 'size', 2L, 'content_type', 'c', " +
      "'checksum', 'd')"
    Seq("CAST", "TRY_CAST").foreach { castFn =>
      Seq("true", "false").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          val expr = s"$castFn(map($struct, 1) AS MAP<FILE, INT>)"
          checkError(
            exception = intercept[AnalysisException](sql(s"SELECT $expr").collect()),
            condition = "DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION",
            sqlState = Some("42K09"),
            parameters = Map(
              "sqlExpr" -> ("\"map(named_struct(uri, a, offset, 1, size, 2, content_type, c, " +
                "checksum, d), 1)\""),
              "srcType" -> ("\"MAP<STRUCT<uri: STRING NOT NULL, offset: BIGINT NOT NULL, " +
                "size: BIGINT NOT NULL, content_type: STRING NOT NULL, " +
                "checksum: STRING NOT NULL>, INT>\""),
              "targetType" -> "\"MAP<FILE, INT>\""),
            queryContext = Array(ExpectedContext(expr, 7, expr.length + 6)))
        }
      }
    }
  }

  test("SELECT * EXCEPT of a field of a FILE is rejected") {
    withTempView("v") {
      sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS id, f, named_struct('f', f, 'n', 1) AS s " +
        "FROM (SELECT CAST(named_struct('uri', '/data/b.txt', 'offset', CAST(NULL AS BIGINT), " +
        "'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), " +
        "'checksum', CAST(NULL AS STRING)) AS FILE) AS f)")
      Seq("false", "true").foreach { singlePass =>
        withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
          Seq("f.uri" -> "v.f", "s.f.uri" -> "v.s.`f`").foreach { case (except, column) =>
            checkError(
              exception = intercept[AnalysisException](sql(s"SELECT * EXCEPT ($except) FROM v")),
              condition = "EXCEPT_NESTED_COLUMN_INVALID_TYPE",
              sqlState = Some("428H2"),
              parameters = Map("columnName" -> column, "dataType" -> "\"FILE\""),
              queryContext = Array(ExpectedContext(s"* EXCEPT ($except)", 7,
                s"* EXCEPT ($except)".length + 6)))
          }
        }
      }
      withTempView("v_nested") {
        sql("CREATE TEMPORARY VIEW v_nested AS SELECT map('k', f) AS m, array(f) AS files FROM v")
        Seq("false", "true").foreach { singlePass =>
          withSQLConf(
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass,
            SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
            SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
            Seq("m.k" -> "v_nested.m['k']", "files.uri" -> "v_nested.files['uri']")
              .foreach { case (except, column) =>
                checkError(
                  exception = intercept[AnalysisException](
                    sql(s"SELECT * EXCEPT ($except) FROM v_nested")),
                  condition = "EXCEPT_NESTED_COLUMN_INVALID_TYPE",
                  sqlState = Some("428H2"),
                  parameters = Map("columnName" -> column, "dataType" -> "\"FILE\""),
                  queryContext = Array(ExpectedContext(s"* EXCEPT ($except)", 7,
                    s"* EXCEPT ($except)".length + 6)))
              }
          }
        }
      }
      checkAnswer(sql("SELECT * EXCEPT (f) FROM v"), Row(1, Row(f2, 1)))
      checkAnswer(sql("SELECT * EXCEPT (s.n) FROM v"), Row(1, f2, Row(f2)))
    }
  }

  test("a FileRef encoder needs the FILE type to be enabled") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      checkError(
        exception = intercept[AnalysisException](Seq(f1).toDS()),
        condition = "UNSUPPORTED_FILE_TYPE",
        parameters = Map.empty)
    }
  }
}
