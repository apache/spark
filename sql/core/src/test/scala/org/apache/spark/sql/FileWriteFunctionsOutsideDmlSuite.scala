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

import java.io.File

import org.scalatest.time.SpanSugar._

import org.apache.spark.{SparkConf, SparkThrowable}
import org.apache.spark.sql.catalyst.plans.logical.ExecuteImmediateCommand
import org.apache.spark.sql.connector.catalog.{InMemoryCatalog, InMemoryRowLevelOperationTableCatalog}
import org.apache.spark.sql.execution.fileref.FileWriteFunctionsOutsideDml
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Tests the rule that keeps CREATE_FILE, COPY_FILE and TRY_COPY_FILE to the statements that store
 * their result, see [[org.apache.spark.sql.execution.fileref.FileWriteFunctionsOutsideDml]].
 */
class FileWriteFunctionsOutsideDmlSuite extends QueryTest with SharedSparkSession {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.FILE_TYPE_ENABLED.key, "true")
    .set(SQLConf.FILE_TYPE_RESTRICT_WRITE_FUNCTIONS_TO_DML.key, "true")
    .set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)
    .set("spark.sql.catalog.rowlevel", classOf[InMemoryRowLevelOperationTableCatalog].getName)

  // A query that writes a file at `path` and returns its reference.
  private def writeQuery(path: String): String = s"create_file('hello', '$path')"

  // The query that `f` runs is rejected for the function, which is named in the error.
  private def notDml(function: String)(f: => Unit): Unit = {
    val e = intercept[AnalysisException] { f }
    assert(e.getCondition === "FILE_CREATING_EXPRESSION_NOT_ALLOWED.NOT_DML")
    assert(e.getMessageParameters.get("functionName") === s"`$function`")
  }

  test("a query that stores nothing rejects the function, and writes no file") {
    withTempDir { dir =>
      val path = new File(dir, "a.txt").getAbsolutePath
      notDml("create_file") {
        sql(s"SELECT create_file(c, p) FROM VALUES ('hello', '$path') AS v(c, p)").collect()
      }
      assert(!new File(path).exists())
    }
  }

  test("analyzed writers remain restricted after disabling the FILE type") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true",
        SQLConf.FILE_TYPE_RESTRICT_WRITE_FUNCTIONS_TO_DML.key -> "true") {
      withTempDir { dir =>
        val path = new File(dir, "disabled.txt").getAbsolutePath
        val query = sql(s"SELECT ${writeQuery(path)}")
        assert(query.queryExecution.analyzed.resolved)
        withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
          notDml("create_file") { query.collect() }
        }
        assert(!new File(path).exists())
      }
    }
  }

  test("deeply nested subqueries without a write function finish quickly") {
    val nested = (1 to 40).foldLeft("SELECT 1 AS c") { (inner, _) => s"SELECT ($inner) AS c" }
    failAfter(60.seconds) {
      checkAnswer(sql(nested), Row(1))
    }
  }

  test("a command's inner query is checked including its subqueries") {
    withTempDir { dir =>
      val path = new File(dir, "inner.txt").getAbsolutePath
      val query = sql(s"SELECT (SELECT ${writeQuery(path)}) AS f").queryExecution.analyzed
      // EXECUTE IMMEDIATE holds its query only in innerChildren, not in children or subqueries.
      val command = ExecuteImmediateCommand(query)
      assert(command.children.isEmpty && command.subqueries.isEmpty)
      val execution = spark.sessionState.executePlan(command)
      notDml("create_file") {
        FileWriteFunctionsOutsideDml.check(execution)
      }
      withSQLConf(SQLConf.FILE_TYPE_RESTRICT_WRITE_FUNCTIONS_TO_DML.key -> "false") {
        FileWriteFunctionsOutsideDml.check(execution)
      }
      assert(!new File(path).exists())

      withTable("inner_ctas_t") {
        sql(s"CREATE TABLE inner_ctas_t USING parquet AS " +
          s"SELECT (SELECT ${writeQuery(path)}) AS f")
        assert(new File(path).exists())
        checkAnswer(sql("SELECT CAST(f AS STRING), f.size FROM inner_ctas_t"), Row("hello", 5L))
      }
    }
  }

  test("a copy in a query that stores nothing is rejected as well") {
    withTempDir { dir =>
      val source = new File(dir, "source.txt").getAbsolutePath
      val destination = new File(dir, "copy.txt").getAbsolutePath
      val file = s"CAST(named_struct('uri', '$source', 'offset', CAST(NULL AS BIGINT), " +
        "'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), " +
        "'checksum', CAST(NULL AS STRING)) AS FILE)"
      notDml("try_copy_file") {
        sql(s"SELECT try_copy_file($file, '$destination')").collect()
      }
      notDml("copy_file") {
        sql(s"SELECT copy_file($file, '$destination')").collect()
      }
    }
  }

  test("the statements that store their result admit the function") {
    withTempDir { dir =>
      withTable("parquet_t", "ctas_t") {
        val a = new File(dir, "a.txt").getAbsolutePath
        val b = new File(dir, "b.txt").getAbsolutePath
        val c = new File(dir, "c.txt").getAbsolutePath
        sql("CREATE TABLE parquet_t (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO parquet_t SELECT 1, ${writeQuery(a)}")
        sql(s"CREATE TABLE ctas_t USING parquet AS SELECT 2 AS id, ${writeQuery(b)} AS f")
        spark.range(1).selectExpr(s"${writeQuery(c)} AS f").write.parquet(
          new File(dir, "dfw").getAbsolutePath)
        assert(new File(a).exists() && new File(b).exists() && new File(c).exists())
        checkAnswer(sql("SELECT id FROM parquet_t"), Seq(Row(1)))
        checkAnswer(sql("SELECT id FROM ctas_t"), Seq(Row(2)))
      }
    }
  }

  test("actions on an insert result do not check or rerun the executed command") {
    withTempDir { dir =>
      withTable("command_result_t") {
        val path = new File(dir, "result.txt").getAbsolutePath
        sql("CREATE TABLE command_result_t (f FILE EXTERNAL) USING parquet")
        val result = sql(s"INSERT INTO command_result_t SELECT ${writeQuery(path)}")
        assert(result.count() === 0L)
        assert(result.take(1).isEmpty)
        val other = new File(dir, "other.txt").getAbsolutePath
        notDml("create_file") {
          result.selectExpr(writeQuery(other)).collect()
        }
        assert(!new File(other).exists())
        checkAnswer(sql("SELECT CAST(f AS STRING) FROM command_result_t"), Row("hello"))
      }
    }
  }

  test("a multi-insert admits the function in either insert") {
    withTempDir { dir =>
      withTable("multi_file", "multi_int") {
        val path = new File(dir, "multi.txt").getAbsolutePath
        sql("CREATE TABLE multi_file (f FILE EXTERNAL) USING parquet")
        sql("CREATE TABLE multi_int (id INT) USING parquet")
        sql(s"""FROM (SELECT 7 AS id) src
           |INSERT INTO multi_file SELECT ${writeQuery(path)}
           |INSERT INTO multi_int SELECT id
           |""".stripMargin)
        checkAnswer(sql("SELECT CAST(f AS STRING) FROM multi_file"), Row("hello"))
        checkAnswer(sql("SELECT id FROM multi_int"), Row(7))
      }
    }
  }

  test("an insert into a v1 insertable relation admits the function") {
    withTempDir { dir =>
      withTable("jdbc_file_t") {
        val url = s"jdbc:h2:${new File(dir, "db").getAbsolutePath}"
        val path = new File(dir, "jdbc.txt").getAbsolutePath
        sql("SELECT CAST(NULL AS STRING) AS uri WHERE false")
          .write.jdbc(url, "files", new java.util.Properties())
        sql(s"CREATE TABLE jdbc_file_t USING org.apache.spark.sql.jdbc " +
          s"OPTIONS (url '$url', dbtable 'files')")
        sql(s"INSERT INTO jdbc_file_t SELECT ${writeQuery(path)}.uri")
        assert(new File(path).exists())
        assert(sql("SELECT uri FROM jdbc_file_t").head().getString(0).endsWith("/jdbc.txt"))
      }
    }
  }

  test("dual-run analysis ignores the bound Hadoop configuration of file writers") {
    withTempDir { dir =>
      withSQLConf(
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_EXPOSE_RESOLVER_GUARD_FAILURE.key -> "true",
          SQLConf.ANALYZER_DUAL_RUN_SAMPLE_RATE.key -> "1.0") {
        val path = new File(dir, "dual.txt").getAbsolutePath
        val query = sql(s"SELECT ${writeQuery(path)} AS f")
        assert(query.schema.fieldNames.toSeq === Seq("f"))
        assert(!new File(path).exists())
      }
    }
  }

  test("an insert into a v2 table admits the function") {
    withTempDir { dir =>
      withTable("testcat.v2_t") {
        val path = new File(dir, "v2.txt").getAbsolutePath
        sql("CREATE TABLE testcat.v2_t (id INT, f FILE EXTERNAL)")
        sql(s"INSERT INTO testcat.v2_t SELECT 3, ${writeQuery(path)}")
        assert(new File(path).exists())
        checkAnswer(sql("SELECT id FROM testcat.v2_t"), Seq(Row(3)))
      }
    }
  }

  test("merge allows file writers only in the values of a single insert clause") {
    withTempDir { dir =>
      withTable("rowlevel.merge_file_t") {
        val path = new File(dir, "merged.txt").getAbsolutePath
        val head = "MERGE INTO rowlevel.merge_file_t t USING (SELECT 1 AS id) s ON t.id = s.id"
        sql("CREATE TABLE rowlevel.merge_file_t (id INT, f FILE EXTERNAL)")
        sql(s"$head WHEN NOT MATCHED THEN INSERT (id, f) VALUES (s.id, ${writeQuery(path)})")
        checkAnswer(sql("SELECT id, CAST(f AS STRING) FROM rowlevel.merge_file_t"), Row(1, "hello"))
        val update = new File(dir, "updated.txt").getAbsolutePath
        val e = intercept[AnalysisException] {
          sql(s"$head WHEN MATCHED THEN UPDATE SET f = ${writeQuery(update)}")
        }
        assert(e.getCondition === "INVALID_NON_DETERMINISTIC_EXPRESSIONS")
        assert(!new File(update).exists())
      }
    }
  }

  test("an explain does not evaluate the query, and is admitted") {
    withTempDir { dir =>
      val path = new File(dir, "explain.txt").getAbsolutePath
      val explained = sql(s"EXPLAIN SELECT create_file(c, p) " +
        s"FROM VALUES ('hello', '$path') AS v(c, p)").collect()
      assert(explained.nonEmpty)
      assert(!new File(path).exists())
    }
  }

  test("planning rejects a table option that would write a file") {
    withTempDir { dir =>
      withTable("testcat.option_t") {
        val path = new File(dir, "option.txt").getAbsolutePath
        val e = intercept[AnalysisException] {
          sql(s"CREATE TABLE testcat.option_t (id INT) OPTIONS ('p' = ${writeQuery(path)}.uri)")
        }
        assert(e.getCondition === "INVALID_SQL_SYNTAX.OPTION_IS_INVALID")
        assert(!new File(path).exists())
      }
    }
  }

  test("a union of non-storing queries is still rejected") {
    withTempDir { dir =>
      val path = new File(dir, "union.txt").getAbsolutePath
      notDml("create_file") {
        sql(s"SELECT ${writeQuery(path)} UNION ALL SELECT ${writeQuery(path)}").collect()
      }
      assert(!new File(path).exists())
    }
  }

  test("a view definition and a cached query reject the function") {
    withTempDir { dir =>
      val path = new File(dir, "view.txt").getAbsolutePath
      val e = intercept[SparkThrowable] {
        sql(s"CREATE TEMPORARY VIEW v_file AS SELECT ${writeQuery(path)}")
      }
      assert(e.getCondition === "FILE_CREATING_EXPRESSION_NOT_ALLOWED.NOT_DML")
      val cached = new File(dir, "cache.txt").getAbsolutePath
      val c = intercept[SparkThrowable] {
        sql(s"CACHE TABLE cached_file AS SELECT ${writeQuery(cached)}")
      }
      assert(c.getCondition === "FILE_CREATING_EXPRESSION_NOT_ALLOWED.NOT_DML")
      assert(!new File(path).exists() && !new File(cached).exists())
    }
  }

  test("the restriction is off with its setting, and a query writes the file") {
    withTempDir { dir =>
      val path = new File(dir, "off.txt").getAbsolutePath
      withSQLConf(SQLConf.FILE_TYPE_RESTRICT_WRITE_FUNCTIONS_TO_DML.key -> "false") {
        sql(s"SELECT ${writeQuery(path)}").collect()
      }
      assert(new File(path).exists())
    }
  }
}
