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
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.Collections
import java.util.concurrent.atomic.AtomicInteger

import org.apache.hadoop.fs.{EtagSource, FileStatus, FileSystem, FSDataOutputStream, Path, RawLocalFileSystem}
import org.apache.hadoop.security.AccessControlException

import org.apache.spark.{SparkConf, SparkThrowable}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.connector.catalog.{Column, Identifier, InMemoryCatalog}
import org.apache.spark.sql.connector.distributions.Distributions
import org.apache.spark.sql.connector.expressions.{Expressions, NullOrdering, SortDirection, SortOrder}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{FileType, LongType}

/**
 * Tests CREATE_FILE, COPY_FILE and TRY_COPY_FILE in SQL: the writes of a statement that stores
 * the result, the modes, the arguments, and the errors. The errors of a task are wrapped by Spark,
 * so they are found in the causes of the exception.
 */
class FileTypeWriteFunctionsSuite extends QueryTest with SharedSparkSession {
  import FileTypeWriteFunctionsSuite._

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(SQLConf.FILE_TYPE_ENABLED.key, "true")
    .set(s"spark.hadoop.fs.$DeniedScheme.impl", classOf[DeniedFileSystem].getName)
    .set(s"spark.hadoop.fs.$CountingScheme.impl", classOf[CountingFileSystem].getName)
    .set("spark.sql.catalog.testcat", classOf[InMemoryCatalog].getName)

  // The condition of the first error in the causes of `e` that has one.
  private def conditionOf(e: Throwable): String =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).collectFirst {
      case t: SparkThrowable if t.getCondition != null => t.getCondition
    }.orNull

  private def failsWith(condition: String)(f: => Unit): Unit = {
    val e = intercept[Throwable] { f }
    assert(conditionOf(e) === condition, e.toString)
  }

  private def contentOf(path: String): String =
    new String(Files.readAllBytes(new File(path).toPath), StandardCharsets.UTF_8)

  private def fileExpr(uri: String): String =
    s"CAST(named_struct('uri', '$uri', 'offset', CAST(NULL AS BIGINT), " +
      "'size', CAST(NULL AS BIGINT), 'content_type', CAST(NULL AS STRING), " +
      "'checksum', CAST(NULL AS STRING)) AS FILE)"

  test("range sorted file writes run once with and without adaptive execution") {
    Seq(true, false).foreach { adaptive =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
        withTempDir { dir =>
          withTable("range_writes") {
            CountingFileSystem.creates.set(0)
            sql("CREATE TABLE range_writes (id BIGINT, f FILE EXTERNAL) USING parquet")
            val dest = s"$CountingScheme:${dir.getAbsolutePath}"
            val query = s"SELECT id, create_file('hello', concat('$dest/', id, '.txt')) " +
              "FROM (SELECT 9 - id AS id FROM range(10)) ORDER BY id"
            val planned = sql(query).queryExecution.executedPlan
            val physical = planned match {
              case adaptivePlan: AdaptiveSparkPlanExec => adaptivePlan.initialPlan
              case other => other
            }
            assert(physical.exists {
              case s: ShuffleExchangeExec =>
                s.outputPartitioning.isInstanceOf[
                  org.apache.spark.sql.catalyst.plans.physical.RangePartitioning]
              case _ => false
            })
            sql(s"INSERT INTO range_writes $query")
            assert(CountingFileSystem.creates.get() === 10)
            checkAnswer(sql("SELECT id, CAST(f AS STRING) FROM range_writes"),
              (0L until 10L).map(id => Row(id, "hello")))
          }
        }
      }
    }
  }

  test("joins reject repeated writes but allow writes behind an exchange") {
    Seq(true, false).foreach { adaptive =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          SQLConf.SHUFFLE_PARTITIONS.key -> "4",
          "spark.sql.crossJoin.enabled" -> "true",
          "spark.sql.autoBroadcastJoinThreshold" -> "-1",
          "spark.sql.adaptive.autoBroadcastJoinThreshold" -> "-1") {
        withTempDir { dir =>
          val dest = s"$CountingScheme:${dir.getAbsolutePath}"
          def writers: DataFrame = spark.range(0, 4, 1, 2).selectExpr("id",
            s"create_file('x', concat('$dest/', id)) AS f")
          val other = spark.range(0, 2, 1, 2).selectExpr("id AS other_id")
          CountingFileSystem.creates.set(0)
          Seq(true, false).foreach { left =>
            val joined = if (left) writers.crossJoin(other) else other.crossJoin(writers)
            failsWith("FILE_CREATING_EXPRESSION_NOT_ALLOWED.JOIN_INPUT") {
              joined.write.parquet(new File(dir, s"rejected-$left").getAbsolutePath)
            }
            assert(CountingFileSystem.creates.get() === 0)
          }
          val safe = writers.repartition(4).crossJoin(other)
          safe.write.parquet(new File(dir, "allowed").getAbsolutePath)
          assert(CountingFileSystem.creates.get() === 4)
        }
      }
    }
  }

  test("broadcast nested loop outer joins reject repeated streamed writes") {
    Seq(true, false).foreach { adaptive =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString) {
        withTempDir { dir =>
          val dest = s"$CountingScheme:${dir.getAbsolutePath}"
          val writes = spark.range(0, 4, 1, 2).selectExpr("id AS write_id",
            s"create_file('x', concat('$dest/', id)) AS f")
          val build = spark.range(2).hint("broadcast")
          val joined = build.join(writes, org.apache.spark.sql.functions.expr("id < write_id"),
            "full_outer")
          CountingFileSystem.creates.set(0)
          failsWith("FILE_CREATING_EXPRESSION_NOT_ALLOWED.JOIN_INPUT") {
            joined.write.parquet(new File(dir, "rejected").getAbsolutePath)
          }
          assert(CountingFileSystem.creates.get() === 0)
          val inner = build.join(writes, org.apache.spark.sql.functions.expr("id < write_id"))
          inner.write.parquet(new File(dir, "allowed").getAbsolutePath)
          assert(CountingFileSystem.creates.get() === 4)
        }
      }
    }
  }

  test("a nested shuffle protects file writes from range sampling") {
    Seq(true, false).foreach { adaptive =>
      withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
        withTempDir { dir =>
          val dest = s"$CountingScheme:${dir.getAbsolutePath}"
          val writes = spark.range(0, 10, 1, 2).selectExpr("9 - id AS id",
            s"create_file('x', concat('$dest/', id)) AS f")
            .repartition(4).where("f IS NOT NULL").orderBy("id")
          CountingFileSystem.creates.set(0)
          writes.write.parquet(new File(dir, "out").getAbsolutePath)
          assert(CountingFileSystem.creates.get() === 10)
        }
      }
    }
  }

  test("range shuffle excludes source columns used only by the file write") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempDir { dir =>
        val source = new File(dir, "source").getAbsolutePath
        spark.range(10).selectExpr("9 - id AS id", "concat('x', id) AS payload")
          .write.parquet(source)
        val dest = s"$CountingScheme:${dir.getAbsolutePath}"
        val writes = spark.read.parquet(source).selectExpr("id",
          s"create_file(payload, concat('$dest/', id)) AS f").orderBy("id")
        val exchange = writes.queryExecution.executedPlan.collectFirst {
          case s: ShuffleExchangeExec if s.outputPartitioning.isInstanceOf[
              org.apache.spark.sql.catalyst.plans.physical.RangePartitioning] => s
        }.get
        assert(!exchange.child.output.exists(_.name == "payload"))
        assert(!exchange.output.exists(_.name == "payload"))
        CountingFileSystem.creates.set(0)
        writes.write.parquet(new File(dir, "out").getAbsolutePath)
        assert(CountingFileSystem.creates.get() === 10)
      }
    }
  }

  test("range partitioning rejects a write below a filter") {
    Seq(true, false).foreach { adaptive =>
      withSQLConf(
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> adaptive.toString,
          SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
        withTempDir { dir =>
          withTable("range_filter") {
            sql("CREATE TABLE range_filter (id BIGINT, f FILE EXTERNAL) USING parquet")
            CountingFileSystem.creates.set(0)
            val dest = s"$CountingScheme:${dir.getAbsolutePath}"
            failsWith("FILE_CREATING_EXPRESSION_NOT_ALLOWED.RANGE_PARTITIONED_INPUT") {
              sql(s"INSERT INTO range_filter SELECT id, f FROM " +
                s"(SELECT id, create_file('x', concat('$dest/', id)) AS f FROM range(10)) " +
                "WHERE f IS NOT NULL ORDER BY id")
            }
            assert(CountingFileSystem.creates.get() === 0)
          }
        }
      }
    }
  }

  test("range repartition and copy write each destination once") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempDir { dir =>
        val source = new File(dir, "source.txt")
        Files.write(source.toPath, "source".getBytes(StandardCharsets.UTF_8))
        val dest = s"$CountingScheme:${dir.getAbsolutePath}"
        CountingFileSystem.creates.set(0)
        val df = spark.range(10).selectExpr("id",
          s"copy_file(${fileExpr(source.toURI.toString)}, concat('$dest/', id)) AS f")
          .repartitionByRange(4, org.apache.spark.sql.functions.col("id"))
        df.write.parquet(new File(dir, "out").getAbsolutePath)
        assert(CountingFileSystem.creates.get() === 10)
      }
    }
  }

  test("range order by a file result fails before writing") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempDir { dir =>
        withTable("range_file_key") {
          sql("CREATE TABLE range_file_key (id BIGINT, f FILE EXTERNAL) USING parquet")
          CountingFileSystem.creates.set(0)
          val dest = s"$CountingScheme:${dir.getAbsolutePath}"
          failsWith("FILE_CREATING_EXPRESSION_NOT_ALLOWED.RANGE_PARTITIONED_INPUT") {
            sql(s"INSERT INTO range_file_key SELECT id, " +
              s"create_file('x', concat('$dest/', id)) AS f FROM range(10) ORDER BY f.uri")
          }
          assert(CountingFileSystem.creates.get() === 0)
        }
      }
    }
  }

  test("top k keeps file writes below the limit") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempDir { dir =>
        withTable("range_limit", "range_limit_baseline") {
          val counts = Seq(false, true).map { excluded =>
            val name = if (excluded) "range_limit_baseline" else "range_limit"
            val rule = if (excluded) {
              "org.apache.spark.sql.execution.fileref.LiftFileWritesAboveRange"
            } else {
              ""
            }
            withSQLConf(SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> rule) {
              sql(s"CREATE TABLE $name (id BIGINT, f FILE EXTERNAL) USING parquet")
              CountingFileSystem.creates.set(0)
              val dest = s"$CountingScheme:${dir.getAbsolutePath}/$name"
              sql(s"INSERT INTO $name SELECT id, " +
                s"create_file('x', concat('$dest/', id)) " +
                "FROM range(0, 10, 1, 2) ORDER BY id LIMIT 2")
              checkAnswer(sql(s"SELECT id FROM $name"), Seq(Row(0L), Row(1L)))
              val files = new File(dir, name).listFiles().map(_.getName).sorted.toSeq
              (CountingFileSystem.creates.get(), files)
            }
          }
          // RangeExec is already ordered: top-K takes two rows from each input partition.
          val expected = (4, Seq("0", "1", "5", "6"))
          assert(counts === Seq(expected, expected))
        }
      }
    }
  }

  test("range writes skip destination evaluation for null content") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4", SQLConf.ANSI_ENABLED.key -> "true") {
      withTempDir { dir =>
        withTable("range_null") {
          sql("CREATE TABLE range_null (id BIGINT, f FILE EXTERNAL) USING parquet")
          val dest = s"$CountingScheme:${dir.getAbsolutePath}"
          sql(s"INSERT INTO range_null SELECT id, create_file(" +
            s"IF(id = 0, NULL, 'x'), IF(id = 0, " +
            s"CAST(CAST(concat('bad', id) AS INT) AS STRING), concat('$dest/', id))) " +
            "FROM range(4) ORDER BY id")
          checkAnswer(sql("SELECT id, f IS NULL FROM range_null"),
            Seq(Row(0L, true), Row(1L, false), Row(2L, false), Row(3L, false)))
        }
      }
    }
  }

  test("range writes preserve the input file name") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempDir { dir =>
        withTable("range_names", "plain_names") {
          val src = new File(dir, "source").getAbsolutePath
          spark.range(10).write.parquet(src)
          spark.read.parquet(src).createOrReplaceTempView("range_name_source")
          try {
            Seq("range_names", "plain_names").foreach { name =>
              sql(s"CREATE TABLE $name (id BIGINT, f FILE EXTERNAL) USING parquet")
              val dest = s"$CountingScheme:${dir.getAbsolutePath}/$name"
              val suffix = if (name == "range_names") " ORDER BY id" else ""
              sql(s"INSERT INTO $name SELECT id, " +
                s"create_file(input_file_name(), concat('$dest/', id)) " +
                s"FROM range_name_source$suffix")
            }
            checkAnswer(sql("SELECT id, CAST(f AS STRING) FROM range_names"),
              sql("SELECT id, CAST(f AS STRING) FROM plain_names"))
          } finally {
            spark.catalog.dropTempView("range_name_source")
          }
        }
      }
    }
  }

  test("range partitioning rejects a partition-dependent wrapper") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempDir { dir =>
        withTable("range_wrapper") {
          sql("CREATE TABLE range_wrapper (id BIGINT, f FILE EXTERNAL, label STRING) " +
            "USING parquet")
          CountingFileSystem.creates.set(0)
          val dest = s"$CountingScheme:${dir.getAbsolutePath}"
          failsWith("FILE_CREATING_EXPRESSION_NOT_ALLOWED.RANGE_PARTITIONED_INPUT") {
            sql(s"INSERT INTO range_wrapper SELECT id, f, " +
              "concat(spark_partition_id(), f.uri) FROM " +
              s"(SELECT id, create_file('x', concat('$dest/', id)) AS f FROM range(10)) " +
              "ORDER BY id")
          }
          assert(CountingFileSystem.creates.get() === 0)
        }
      }
    }
  }

  test("non-strict ordered V2 writes evaluate file functions once") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "true",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempDir { dir =>
        withTable("testcat.v2_range") {
          val catalog = spark.sessionState.catalogManager.catalog("testcat")
            .asInstanceOf[InMemoryCatalog]
          val order = Array[SortOrder](Expressions.sort(Expressions.column("id"),
            SortDirection.ASCENDING, NullOrdering.NULLS_FIRST))
          catalog.createTable(Identifier.of(Array.empty, "v2_range"),
            Array(Column.create("id", LongType), Column.create("f", FileType.external)),
            Array.empty, Collections.emptyMap[String, String](), Distributions.ordered(order),
            Array.empty, None, None, distributionStrictlyRequired = false)
          CountingFileSystem.creates.set(0)
          val dest = s"$CountingScheme:${dir.getAbsolutePath}"
          sql(s"INSERT INTO testcat.v2_range SELECT id, " +
            s"create_file('x', concat('$dest/', id)) FROM range(10)")
          assert(CountingFileSystem.creates.get() === 10)
          assert(sql("SELECT * FROM testcat.v2_range").count() === 10)
        }
      }
    }
  }

  test("multi-insert rejects the unsafe branch before it writes") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempDir { dir =>
        withTable("range_multi", "range_other") {
          sql("CREATE TABLE range_multi (id BIGINT, f FILE EXTERNAL) USING parquet")
          sql("CREATE TABLE range_other (id BIGINT) USING parquet")
          CountingFileSystem.creates.set(0)
          val dest = s"$CountingScheme:${dir.getAbsolutePath}"
          failsWith("FILE_CREATING_EXPRESSION_NOT_ALLOWED.RANGE_PARTITIONED_INPUT") {
            sql(s"FROM range(10) INSERT INTO range_other SELECT id " +
              s"INSERT INTO range_multi SELECT id, " +
              s"create_file('x', concat('$dest/', id)) AS f ORDER BY f.uri")
          }
          assert(CountingFileSystem.creates.get() === 0)
        }
      }
    }
  }

  test("non-file sorts are unchanged by the file-write rule") {
    val plan = spark.range(10).orderBy("id").queryExecution.optimizedPlan
    assert(org.apache.spark.sql.execution.fileref.LiftFileWritesAboveRange(plan).fastEquals(plan))
  }

  test("range partitioning rejects a file read in the writer projection") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempDir { dir =>
        val source = new File(dir, "source.txt")
        Files.write(source.toPath, "source".getBytes(StandardCharsets.UTF_8))
        withTable("range_read") {
          sql("CREATE TABLE range_read (id BIGINT, f FILE EXTERNAL, content STRING) " +
            "USING parquet")
          CountingFileSystem.creates.set(0)
          val dest = s"$CountingScheme:${dir.getAbsolutePath}"
          failsWith("FILE_CREATING_EXPRESSION_NOT_ALLOWED.RANGE_PARTITIONED_INPUT") {
            sql(s"INSERT INTO range_read SELECT id, " +
              s"create_file('x', concat('$dest/', id)), " +
              s"CAST(${fileExpr(source.toURI.toString)} AS STRING) " +
              "FROM (SELECT 9 - id AS id FROM range(10)) ORDER BY id")
          }
          assert(CountingFileSystem.creates.get() === 0)
        }
      }
    }
  }

  test("range guard checks resolved writers after the FILE flag changes") {
    withSQLConf(SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
        SQLConf.FILE_TYPE_ENABLED.key -> "true",
        SQLConf.FILE_TYPE_RESTRICT_WRITE_FUNCTIONS_TO_DML.key -> "false",
        SQLConf.SHUFFLE_PARTITIONS.key -> "4") {
      withTempDir { dir =>
        val dest = s"$CountingScheme:${dir.getAbsolutePath}"
        val frame = spark.range(10).selectExpr("9 - id AS id").selectExpr("id",
          s"create_file('x', concat('$dest/', id)) AS f")
          .where("f IS NOT NULL").orderBy("id")
        val physical = frame.queryExecution.sparkPlan
        CountingFileSystem.creates.set(0)
        withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
          val prepared = org.apache.spark.sql.execution.exchange.EnsureRequirements()(physical)
          failsWith("FILE_CREATING_EXPRESSION_NOT_ALLOWED.RANGE_PARTITIONED_INPUT") {
            org.apache.spark.sql.execution.fileref.CheckFileWritesBelowRange(prepared)
          }
        }
        assert(CountingFileSystem.creates.get() === 0)
      }
    }
  }

  test("the default mode writes the file, and a table stores its reference") {
    withTempDir { dir =>
      val file = new File(dir, "hello.txt").getAbsolutePath
      withTable("t") {
        sql("CREATE TABLE t (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO t SELECT 1, create_file('hello, world', '$file')")
        assert(contentOf(file) === "hello, world")
        checkAnswer(
          sql("SELECT id, CAST(f AS STRING), f.size, f.content_type FROM t"),
          Seq(Row(1, "hello, world", 12L, "text/plain")))
      }
    }
  }

  test("create, skip and copy return the checksum reported by storage") {
    withTempDir { dir =>
      val sourceFile = new File(dir, "input.etag")
      val source = s"$DeniedScheme:${sourceFile.getAbsolutePath}"
      val localSource = fileExpr(sourceFile.toURI.toString)
      val copy = s"$DeniedScheme:${new File(dir, "copy.etag").getAbsolutePath}"
      withTable("etag_files") {
        sql("CREATE TABLE etag_files (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO etag_files SELECT 1, create_file('first', '$source')")
        sql(s"INSERT INTO etag_files SELECT 2, create_file('second', '$source', 'skip')")
        sql(s"INSERT INTO etag_files SELECT 3, copy_file($localSource, '$copy')")
        checkAnswer(sql("SELECT id, f.checksum FROM etag_files"), Seq(
          Row(1, "ETAG:\"input.etag\""), Row(2, "ETAG:\"input.etag\""),
          Row(3, "ETAG:\"copy.etag\"")))
      }
    }
  }

  test("the arguments can be named, and the content type is the one given") {
    withTempDir { dir =>
      val csv = new File(dir, "rows.csv").getAbsolutePath
      withTable("named") {
        sql("CREATE TABLE named (id INT, f FILE EXTERNAL) USING parquet")
        sql("INSERT INTO named SELECT 2, create_file(content => 'a,b', " +
          s"destination_path => '$csv', if_file_exists => 'Error', content_type => 'text/csv')")
        checkAnswer(
          sql("SELECT f.content_type, f.size FROM named"),
          Seq(Row("text/csv", 3L)))
      }
    }
  }

  test("the default mode fails for an existing file, and skip and overwrite do not") {
    withTempDir { dir =>
      val file = new File(dir, "a.txt").getAbsolutePath
      withTable("modes") {
        sql("CREATE TABLE modes (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO modes SELECT 1, create_file('first', '$file')")
        failsWith("CREATE_FILE_ERROR.FILE_ALREADY_EXISTS") {
          sql(s"INSERT INTO modes SELECT 2, create_file('second', '$file')")
        }
        // Skip keeps the existing file, and its reference has the size and no content type.
        sql(s"INSERT INTO modes SELECT 3, create_file('third', '$file', 'SKIP')")
        assert(contentOf(file) === "first")
        checkAnswer(
          sql("SELECT id, f.size, f.content_type FROM modes WHERE id = 3"),
          Seq(Row(3, 5L, null)))
        sql(s"INSERT INTO modes SELECT 4, create_file('fourth', '$file', 'Overwrite')")
        assert(contentOf(file) === "fourth")
      }
    }
  }

  test("copy_file copies a file into a table, and the copy keeps the content type") {
    withTempDir { dir =>
      val source = new File(dir, "source.txt").getAbsolutePath
      val copy = new File(dir, "copy.txt").getAbsolutePath
      withTable("src", "copies") {
        sql("CREATE TABLE src (id INT, f FILE EXTERNAL) USING parquet")
        sql("INSERT INTO src SELECT 1, create_file('copied bytes', '" + source +
          "', 'error', 'text/x-source')")
        sql("CREATE TABLE copies (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO copies SELECT id, copy_file(f, '$copy') FROM src")
        assert(contentOf(copy) === "copied bytes")
        checkAnswer(
          sql("SELECT id, CAST(f AS STRING), f.content_type FROM copies"),
          Seq(Row(1, "copied bytes", "text/x-source")))
      }
    }
  }

  test("try_copy_file gives NULL for a missing source, and copy_file is an error") {
    withTempDir { dir =>
      val missing = new File(dir, "missing.txt").getAbsolutePath
      val copy = new File(dir, "copy.txt").getAbsolutePath
      withTable("try_copies") {
        sql("CREATE TABLE try_copies (f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO try_copies SELECT try_copy_file(${fileExpr(missing)}, '$copy')")
        checkAnswer(sql("SELECT f IS NULL FROM try_copies"), Seq(Row(true)))
        assert(!new File(copy).exists())
        failsWith("COPY_FILE_ERROR.FILE_NOT_EXISTS") {
          sql(s"INSERT INTO try_copies SELECT copy_file(${fileExpr(missing)}, '$copy')")
        }
      }
    }
  }

  test("a NULL content is NULL, and a missing content or destination is an error") {
    withTempDir { dir =>
      val file = new File(dir, "a.txt").getAbsolutePath
      withTable("nulls") {
        sql("CREATE TABLE nulls (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO nulls SELECT 1, create_file(NULL, '$file')")
        checkAnswer(sql("SELECT f IS NULL FROM nulls"), Seq(Row(true)))
        assert(!new File(file).exists())
        val e = intercept[SparkThrowable] {
          sql("SELECT create_file(destination_path => 'x')")
        }
        assert(e.getCondition === "CREATE_FILE_ILLEGAL_USAGE.CONTENT_REQUIRED")
        failsWith("CREATE_FILE_ILLEGAL_USAGE.DESTINATION_PATH_REQUIRED") {
          sql("INSERT INTO nulls SELECT 2, create_file('x', NULL)")
        }
      }
    }
  }

  test("an unknown mode is an error of the statement") {
    withTempDir { dir =>
      val file = new File(dir, "a.txt").getAbsolutePath
      withTable("bad_mode") {
        sql("CREATE TABLE bad_mode (f FILE EXTERNAL) USING parquet")
        failsWith("CREATE_FILE_ILLEGAL_USAGE.IF_FILE_EXISTS_MODE") {
          sql(s"INSERT INTO bad_mode SELECT create_file('x', '$file', 'bogus')")
        }
        failsWith("COPY_FILE_ILLEGAL_USAGE.IF_FILE_EXISTS_MODE") {
          sql(s"INSERT INTO bad_mode SELECT copy_file(${fileExpr(file)}, '$file', 'bogus')")
        }
      }
    }
  }

  test("the functions are rejected when the FILE type is disabled") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      val e = intercept[AnalysisException] {
        sql("SELECT create_file('x', '/a')")
      }
      assert(e.getCondition === "UNSUPPORTED_FILE_TYPE")
    }
  }

  test("a write to a denied path and a copy of a denied file fail with the authorization errors") {
    withTempDir { dir =>
      val locked = s"$DeniedScheme://${new File(dir, "locked.txt").getAbsolutePath}"
      withTable("denied") {
        sql("CREATE TABLE denied (f FILE EXTERNAL) USING parquet")
        failsWith("CREATE_FILE_AUTHORIZATION_ERROR.WRITE_UNAUTHORIZED") {
          sql(s"INSERT INTO denied SELECT create_file('x', '$locked')")
        }
        val secret = new File(dir, "secret.txt")
        Files.write(secret.toPath, "top".getBytes(StandardCharsets.UTF_8))
        val source = s"$DeniedScheme://${secret.getAbsolutePath}"
        val copy = new File(dir, "copy.txt").getAbsolutePath
        failsWith("COPY_FILE_AUTHORIZATION_ERROR.READ_UNAUTHORIZED") {
          sql(s"INSERT INTO denied SELECT copy_file(${fileExpr(source)}, '$copy')")
        }
        // TRY_COPY_FILE gives NULL for a source that cannot be read.
        sql(s"INSERT INTO denied SELECT try_copy_file(${fileExpr(source)}, '$copy')")
        checkAnswer(sql("SELECT f IS NULL FROM denied"), Seq(Row(true)))
        assert(!new File(copy).exists())
      }
    }
  }
}

object FileTypeWriteFunctionsSuite {

  /** The scheme of the local file system that refuses some files, see [[DeniedFileSystem]]. */
  val DeniedScheme = "deniedlocal"
  val CountingScheme = "countinglocal"

  object CountingFileSystem {
    val creates: AtomicInteger = new AtomicInteger()
  }

  // Counts creates in the local executor so tests can detect a sampling write.
  class CountingFileSystem extends RawLocalFileSystem {
    override def getScheme: String = CountingScheme
    override def getUri: URI = URI.create(s"$CountingScheme:///")

    override def create(f: Path, overwrite: Boolean): FSDataOutputStream = {
      CountingFileSystem.creates.incrementAndGet()
      FileSystem.getLocal(getConf).getRawFileSystem.create(new Path(f.toUri.getPath), overwrite)
    }
  }

  /**
   * The local file system under a scheme of its own. It refuses to create a file whose name starts
   * with `locked`, and to read the status of a file whose name starts with `secret`. It reports
   * a synthetic ETag for .etag files to exercise checksum propagation without an object store.
   */
  class DeniedFileSystem extends RawLocalFileSystem {
    override def getScheme: String = DeniedScheme

    override def getUri: URI = URI.create(s"$DeniedScheme:///")

    override def create(f: Path, overwrite: Boolean): FSDataOutputStream = {
      if (f.getName.startsWith("locked")) throw new AccessControlException(s"Denied: $f")
      FileSystem.getLocal(getConf).getRawFileSystem.create(new Path(f.toUri.getPath), overwrite)
    }

    override def getFileStatus(f: Path): FileStatus = {
      if (f.getName.startsWith("secret")) throw new AccessControlException(s"Denied: $f")
      val local = FileSystem.getLocal(getConf).getRawFileSystem
      val status = local.getFileStatus(new Path(f.toUri.getPath))
      if (f.getName.endsWith(".etag")) {
        new FileStatus(status) with EtagSource {
          override def getEtag: String = f.getName
        }
      } else {
        status
      }
    }
  }
}
