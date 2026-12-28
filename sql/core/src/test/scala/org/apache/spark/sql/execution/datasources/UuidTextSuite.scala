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

package org.apache.spark.sql.execution.datasources

import java.util.UUID

import org.apache.spark.SparkException
import org.apache.spark.sql.{AnalysisException, DataFrame, DataFrameReader, QueryTest, Row}
import org.apache.spark.sql.execution.datasources.parquet.ParquetUuidTestUDT
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

class UuidTextSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  private val id = UUID.fromString("00112233-4455-6677-8899-aabbccddeeff")
  private val compact = "00112233445566778899AABBCCDDEEFF"
  private val max = UUID.fromString("ffffffff-ffff-ffff-ffff-ffffffffffff")

  gridTest("SPARK-62609: explicit UUID file schemas and string inference")(
      Seq(("csv", "csv"), ("csv", ""), ("xml", ""))) { case (format, v1) =>
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> v1) {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        val df = sql(s"SELECT * FROM VALUES (0, UUID '$compact'), (1, UUID '$max'), " +
          "(2, NULL) AS t(n, id)")
        df.coalesce(1).write.format(format).option("rowTag", "row").save(path)
        val text = spark.read.textFile(path).collect().mkString
        assert(text.contains(id.toString) && text.contains(max.toString) && !text.contains("[B@"))
        def reader: DataFrameReader = spark.read.format(format).option("rowTag", "row")
          .option("inferSchema", "true").option("mode", "FAILFAST")
        val schema = df.schema
        val typed = reader.schema(schema).load(path)
        checkAnswer(typed, Seq(Row(0, id), Row(1, max), Row(2, null)))
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          checkError(
            exception = intercept[AnalysisException](reader.schema(schema).load(path)),
            condition = "UNSUPPORTED_UUID_TYPE")
        }
        val inferred = reader.load(path)
        val name = if (format == "csv") "_c1" else "id"
        assert(inferred.schema(name).dataType == StringType)
        checkAnswer(inferred.select(name), Seq(Row(id.toString), Row(max.toString), Row(null)))
      }
    }
  }

  test("SPARK-62609: SQL inference, canonical text and null UUIDs") {
    for (enabled <- Seq(true, false)) {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> enabled.toString) {
        checkAnswer(sql(s"SELECT schema_of_csv('$id'), " +
          s"schema_of_xml('<row><id>$id</id></row>')"),
          Row("STRUCT<_c0: STRING>", "STRUCT<id: STRING>"))
      }
    }
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      checkAnswer(sql(s"SELECT to_csv(from_csv('$compact,NA', 'id UUID, n UUID', " +
        "map('nullValue', 'NA')), map('nullValue', 'NA'))"), Row(s"$id,NA"))
      checkAnswer(sql(s"""SELECT to_xml(from_xml('<row id="$compact"/>', '_id UUID'))"""),
        Row(s"""<ROW id="$id"/>"""))
      checkAnswer(sql("SELECT from_csv(NULL, 'id UUID'), from_xml(NULL, 'id UUID'), " +
        "from_csv('1,', 'n INT, id UUID').id, from_xml('<row><id/></row>', 'id UUID').id"),
        Row(null, null, null, null))
    }
  }

  testWithWholeStageCodegenOnAndOff("SPARK-62609: to_csv of a single null UUID") { _ =>
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.LEGACY_NULL_VALUE_WRITTEN_AS_QUOTED_EMPTY_STRING_CSV.key -> "false") {
      val data = spark.range(2).selectExpr(
        s"to_csv(struct(if(id = 0, UUID '$compact', NULL)))")
      checkAnswer(data, Seq(Row(id.toString), Row(null)))
    }
  }

  testWithWholeStageCodegenOnAndOff("SPARK-62609: to_csv of a single null integer") { _ =>
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "false",
        SQLConf.LEGACY_NULL_VALUE_WRITTEN_AS_QUOTED_EMPTY_STRING_CSV.key -> "false") {
      val data = spark.range(2).selectExpr("to_csv(struct(if(id = 0, 7, NULL)))")
      checkAnswer(data, Seq(Row("7"), Row(null)))
    }
  }

  gridTest("SPARK-62609: malformed UUIDs follow the parse mode and preserve siblings")(
      Seq("csv", "xml")) { format =>
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      def record(value: String): String = if (format == "csv") {
        s"$value,7"
      } else {
        s"<row><id>$value</id><n>7</n></row>"
      }
      val malformed = Seq("1-1-1-1-1", s" $id", s"$id ", s"{$id}", "urn:uuid:" + id,
        compact.drop(1), compact + "0", compact.drop(1) + "X", id.toString.replace('-', ':'))
        .map(record)
      val input = (malformed ++ Seq(record("NA"), record(compact))).toDS()
      def read(mode: String): DataFrame = {
        val reader = spark.read.schema("id UUID, n INT, bad STRING")
          .option("mode", mode).option("nullValue", "NA")
          .option("ignoreSurroundingSpaces", "false").option("columnNameOfCorruptRecord", "bad")
        if (format == "csv") reader.csv(input) else reader.xml(input)
      }
      val valid = Seq(Row(null, 7, null), Row(id, 7, null))
      checkAnswer(read("PERMISSIVE"), malformed.map(s => Row(null, 7, s)) ++ valid)
      checkAnswer(read("DROPMALFORMED"), valid)
      val invalid = if (format == "csv") {
        s"$compact,,bad"
      } else {
        s"<row><first>$compact</first><id>bad</id></row>"
      }
      val failFast = sql(s"SELECT from_$format('$invalid', 'first UUID, n INT, id UUID', " +
        "map('mode', 'FAILFAST'))")
      checkError(
        exception = intercept[SparkException](failFast.collect()),
        condition = "MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION",
        parameters = Map("badRecord" -> s"[$id,null,null]", "failFastMode" -> "FAILFAST"))
    }
  }

  gridTest("SPARK-62609: UUID partitions, file metadata and explicit UUID fields")(
      Seq("csv", "xml")) { format =>
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.USE_V1_SOURCE_LIST.key -> format) {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        val df = sql(s"SELECT UUID '$max' AS id, UUID '$compact' AS p")
        df.write.format(format).option("rowTag", "row").partitionBy("p").save(path)
        def reader: DataFrameReader = spark.read.format(format).option("rowTag", "row")
        val typed = reader.schema(df.schema).load(path)
        checkAnswer(typed.where(s"p = UUID '$compact'").selectExpr(
          "id", "p", s"_metadata.file_path LIKE '%/p=$id/%'", "_metadata.file_size > 0"),
          Row(max, id, true, true))
        val inferred = reader.load(path)
        assert(inferred.schema("p").dataType == StringType)
        checkAnswer(inferred.select("p"), Row(id.toString))
      }
    }
  }

  test("SPARK-62609: CSV and XML Dataset readers and SQL functions check the preview") {
    val csv = Seq(compact).toDS()
    val xml = Seq(s"""<row id="$compact"/>""").toDS()
    for (dt <- Seq(UuidType, new ParquetUuidTestUDT)) {
      val schema = new StructType().add("_id", dt)
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
        val df = spark.read.schema(schema).csv(csv)
        checkAnswer(df, Row(id))
        checkAnswer(spark.read.schema(schema).xml(xml), Row(id))
        val output = df.selectExpr("to_csv(struct(_id))", "to_xml(struct(_id))")
        val row = output.rdd.first()
        assert(row.getString(0) == id.toString)
        assert(row.getString(1).contains(s"""id="$id""""))
        withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "false") {
          checkError(
            exception = intercept[AnalysisException](spark.read.schema(schema).csv(csv)),
            condition = "UNSUPPORTED_UUID_TYPE")
          checkError(
            exception = intercept[AnalysisException](spark.read.schema(schema).xml(xml)),
            condition = "UNSUPPORTED_UUID_TYPE")
          for (format <- Seq("csv", "xml")) {
            val e = intercept[AnalysisException] {
              df.selectExpr(s"to_$format(struct(_id))").queryExecution.analyzed
            }
            assert(e.getCondition == "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE", e)
          }
        }
      }
    }
  }

  test("SPARK-62609: XML attributes, nested elements, repeated values and string map keys") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val schema = "_id UUID, a ARRAY<UUID>, s STRUCT<_id: UUID, _VALUE: UUID>, " +
        "m MAP<STRING, UUID>"
      val xml = s"""<row id="$compact"><a>$max</a><a>NA</a>""" +
        s"""<s id="$max">$id</s><m><k>$compact</k></m></row>"""
      val options = "map('nullValue', 'NA')"
      val df = Seq(xml).toDF("xml").selectExpr(s"from_xml(xml, '$schema', $options) AS v")
      val expected = Row(id, Seq(max, null), Row(max, id), Map("k" -> id))
      checkAnswer(df.select("v.*"), expected)
      val encoded = df.selectExpr(s"to_xml(v, $options) AS xml")
      checkAnswer(encoded.selectExpr(s"from_xml(xml, '$schema', $options) AS v").select("v.*"),
        expected)
    }
  }

  test("SPARK-62609: from_xml keeps its handling of malformed non-UUID value tags") {
    for (enabled <- Seq(true, false)) {
      withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> enabled.toString) {
        val input = Seq("""<row n="1">bad</row>""").toDF("xml")
        checkAnswer(input.selectExpr("from_xml(xml, '_n INT, _VALUE INT') AS v").select("v.*"),
          Row(null, null))
      }
    }
  }

  gridTest("SPARK-62609: malformed XML UUID value tags preserve attributes and later rows")(
      Seq(true, false)) { legacy =>
    withSQLConf(
        SQLConf.UUID_TYPE_ENABLED.key -> "true",
        SQLConf.LEGACY_XML_PARSER_ENABLED.key -> legacy.toString) {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        Seq(s"""<rows><row n="1">bad</row><row n="2">$compact</row></rows>""")
          .toDS().write.text(path)
        def read(mode: String): DataFrame = spark.read.schema("_n INT, _VALUE UUID")
          .option("rowTag", "row").option("mode", mode).xml(path)
        checkAnswer(read("PERMISSIVE"), Seq(Row(1, null), Row(2, id)))
        checkAnswer(read("DROPMALFORMED"), Row(2, id))
      }
    }
  }

  test("SPARK-62609: XML rejects complex UUID attributes before overwriting files") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        spark.range(1).write.parquet(path)
        for ((prefix, expr) <- Seq(
            "_" -> s"array(UUID '$id') AS _ids",
            "attr_" -> "named_struct('attr_ids', CAST(NULL AS ARRAY<UUID>)) AS s",
            "_" -> s"map('x', array(UUID '$id')) AS m")) {
          val e = intercept[AnalysisException] {
            sql(s"SELECT $expr").write.mode("overwrite").option("rowTag", "r")
              .option("attributePrefix", prefix).xml(path)
          }
          assert(e.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
          checkAnswer(spark.read.parquet(path), Row(0L))
        }
      }
    }
  }

  test("SPARK-62609: XML UUID attributes and map attributes round trip") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val data = sql(s"SELECT named_struct('m', map('_id', UUID '$id')) AS s")
      checkAnswer(data.selectExpr("from_xml(to_xml(s), 'm MAP<STRING, UUID>').m"),
        Row(Map("_id" -> id)))
      val tags = sql(s"SELECT from_xml('<r><u>  </u><v>$compact</v></r>', " +
        "'u UUID, v UUID, bad STRING', map('columnNameOfCorruptRecord','bad')) AS s")
      checkAnswer(tags.select("s.*"), Row(null, id, null))
    }
  }

  test("SPARK-62609: XML UUID conversion failures preserve siblings and array positions") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val xml = s"""<r><s id="bad"><n>7</n></s><t n="8">bad</t>""" +
        s"<m><a>$compact</a><b>bad</b></m><a>bad</a><a>$max</a><tail>9</tail></r>"
      val schema = "s STRUCT<_id: UUID, n: INT>, t STRUCT<_n: INT, _VALUE: UUID>, " +
        "m MAP<STRING, UUID>, a ARRAY<UUID>, tail INT, bad STRING"
      val df = Seq(xml).toDF("xml").selectExpr(
        s"from_xml(xml, '$schema', map('columnNameOfCorruptRecord', 'bad')) AS v")
      checkAnswer(df.select("v.*"),
        Row(Row(null, 7), Row(8, null), Map("a" -> id, "b" -> null), Seq(null, max), 9, xml))
    }
  }

  test("SPARK-62609: XML scalar UUID value tags can span text events") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val xml = s"<r>${compact.take(16)}<!-- split -->${compact.drop(16)}</r>"
      checkAnswer(Seq(xml).toDF("xml").selectExpr("from_xml(xml, '_VALUE UUID')._VALUE"),
        Row(id))
    }
  }

  test("SPARK-62609: XML UUID value tag and custom attribute prefix are respected") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val data = sql(s"SELECT named_struct('x_id', UUID '$id', 'x_val', UUID '$max') AS s")
      val opts = "map('attributePrefix', 'x_', 'valueTag', 'x_val')"
      val encoded = data.selectExpr(s"to_xml(s, $opts) AS xml")
      checkAnswer(encoded.selectExpr(s"from_xml(xml, 'x_id UUID, x_val UUID', $opts) AS s")
        .select("s.*"), Row(id, max))
      val invalid = sql(s"SELECT array(UUID '$id') AS x_ids")
      val error = intercept[AnalysisException] {
        invalid.selectExpr(s"to_xml(struct(*), $opts)").queryExecution.analyzed
      }
      assert(error.getCondition == "DATATYPE_MISMATCH.UNSUPPORTED_INPUT_TYPE")
    }
  }

  test("SPARK-62609: a nested XML UUID failure preserves sibling elements and parse mode") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      val xml = "<r><s><id>bad</id><n>7</n></s><tail>9</tail></r>"
      val schema = "s STRUCT<id: UUID, n: INT>, tail INT, bad STRING"
      val df = Seq(xml).toDF("xml")
      def parsed(mode: String): DataFrame = df.selectExpr(
        s"from_xml(xml, '$schema', map('mode', '$mode', 'columnNameOfCorruptRecord', 'bad')) AS v")
      checkAnswer(parsed("PERMISSIVE").select("v.*"), Row(Row(null, 7), 9, xml))
      val error = intercept[SparkException](parsed("FAILFAST").collect())
      assert(error.getMessage.contains("MALFORMED_RECORD_IN_PARSING"), error)
    }
  }

  test("SPARK-62609: XML rejects UUID arrays as map values") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      intercept[AnalysisException] {
        sql(s"SELECT from_xml('<r><m><k>$compact</k></m></r>', " +
          "'m MAP<STRING, ARRAY<UUID>>')").queryExecution.analyzed
      }
      intercept[AnalysisException] {
        sql(s"SELECT to_xml(named_struct('m', map('k', array(UUID '$id'))))")
          .queryExecution.analyzed
      }
    }
  }

  test("SPARK-62609: UUID map keys fail before CSV or XML overwrite") {
    withSQLConf(SQLConf.UUID_TYPE_ENABLED.key -> "true") {
      for (format <- Seq("csv", "xml")) {
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          spark.range(1).write.parquet(path)
          val df = sql("SELECT CAST(NULL AS MAP<UUID, BIGINT>) AS m")
          val e = intercept[AnalysisException] {
            df.write.mode("overwrite").format(format).option("rowTag", "row").save(path)
          }
          assert(e.getCondition == "UNSUPPORTED_DATA_TYPE_FOR_DATASOURCE")
          checkAnswer(spark.read.parquet(path), Row(0L))
        }
      }
    }
  }
}
