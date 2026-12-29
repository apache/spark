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
import java.nio.file.{AccessDeniedException, Files}

import org.apache.hadoop.fs.{FileStatus, Path, RawLocalFileSystem}

import org.apache.spark.{SparkRuntimeException, SparkThrowable}
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.FunctionRegistry
import org.apache.spark.sql.catalyst.expressions.{BloomFilterMightContain, CodegenObjectFactoryMode}
import org.apache.spark.sql.catalyst.expressions.fileref.{FileStorageExpression, LoadFileContent, ToFile, TryToFile}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LocalRelation, LogicalPlan, Project}
import org.apache.spark.sql.execution.ExtendedMode
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.functions.{call_function, col}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamTest
import org.apache.spark.sql.types.{FileType, LongType, StructType}

/**
 * Tests for TO_FILE and TRY_TO_FILE, which make a FILE value from a path: the metadata of the
 * value, the errors, the filters that the optimizer pushes below them, the planners that must not
 * look up a file, the analyzers, the code generation modes and streaming.
 */
class FileTypeToFileSuite extends StreamTest with AdaptiveSparkPlanHelper {
  import testImplicits._

  private def writeFile(dir: File, name: String, content: String): File = {
    val file = new File(dir, name)
    Files.write(file.toPath, content.getBytes(StandardCharsets.UTF_8))
    file
  }

  // The error of a lookup reaches the driver wrapped in the exception of the failed job.
  private def toFileError(body: => Any): SparkThrowable = {
    val e = intercept[Throwable](body)
    Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).collectFirst {
      case t: SparkThrowable if Option(t.getCondition).exists(_.startsWith("TO_FILE_")) => t
    }.getOrElse(fail(s"No TO_FILE error in the chain of $e", e))
  }

  private def toFilesIn(plan: LogicalPlan): Seq[FileStorageExpression] = plan.flatMap { p =>
    p.expressions.flatMap(_.collect { case e: ToFile => e; case e: TryToFile => e })
  }

  // The driver never looks up or opens a file in the file system that records, see
  // FileTypeDriverAccessFileSystem.
  private def assertNoDriverAccess(): Unit = {
    assert(FileTypeDriverAccessFileSystem.driverAccesses.isEmpty,
      FileTypeDriverAccessFileSystem.driverAccesses.mkString(", "))
  }

  // Runs `body` with the file system that records the accesses of the driver, from a clean state.
  private def withDriverAccessFs(body: => Unit): Unit = {
    withSQLConf(FileTypeDriverAccessFileSystem.conf) {
      FileTypeDriverAccessFileSystem.clear()
      try body finally FileTypeDriverAccessFileSystem.clear()
    }
  }

  // Registers the view `paths` of (id INT, path STRING) over a Parquet table, so that the paths
  // come from a scan that the tasks run, as they do from a table.
  private def withPathsView(rows: (Int, String)*)(body: => Unit): Unit = {
    withTempPath { dir =>
      rows.toDF("id", "path").write.parquet(dir.getCanonicalPath)
      withTempView("paths") {
        spark.read.parquet(dir.getCanonicalPath).createOrReplaceTempView("paths")
        body
      }
    }
  }

  test("TO_FILE makes a FILE value with the path as given and the size of the file") {
    withTempDir { dir =>
      val file = writeFile(dir, "a.txt", "abc")
      val paths = Seq(file.getAbsolutePath, file.toURI.toString,
        file.getParent + "/./" + file.getName)
      paths.foreach { p =>
        Seq("to_file", "try_to_file").foreach { f =>
          checkAnswer(
            sql(s"SELECT $f('$p').uri, $f('$p').offset, $f('$p').size, " +
              s"$f('$p').content_type, $f('$p').checksum"),
            Row(p, null, 3L, null, null))
        }
      }
      val p = file.getAbsolutePath
      val df =
        sql(s"SELECT to_file('$p') AS f, try_to_file('$p') AS t, typeof(to_file('$p')) AS ty")
      assert(df.schema === new StructType()
        .add("f", FileType(), nullable = false)
        .add("t", FileType())
        .add("ty", "string", nullable = false))
      checkAnswer(df.select("f.size", "t.size", "ty"), Row(3L, 3L, "file"))
      // The value refers to the file, whose bytes a cast reads.
      checkAnswer(sql(s"SELECT CAST(to_file('$p') AS STRING)"), Row("abc"))
      // The name of the column is the call.
      assert(sql(s"SELECT to_file('$p')").columns.toSeq === Seq(s"to_file($p)"))
      // A NULL path is NULL.
      checkAnswer(sql("SELECT to_file(NULL), try_to_file(NULL), to_file(CAST(NULL AS STRING))"),
        Row(null, null, null))
      // The DataFrame API calls the functions by name.
      checkAnswer(
        Seq(p).toDF("p").select(call_function("to_file", col("p")).getField("size")),
        Row(3L))
    }
  }

  test("a missing file fails TO_FILE, whatever the ANSI mode is, and gives NULL for TRY_TO_FILE") {
    withTempDir { dir =>
      val missing = new File(dir, "missing.txt").getAbsolutePath
      Seq("true", "false").foreach { ansi =>
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansi) {
          checkError(
            exception = toFileError(sql(s"SELECT to_file('$missing')").collect()),
            condition = "TO_FILE_ERROR.FILE_NOT_EXISTS",
            sqlState = Some("58030"),
            parameters = Map("path" -> missing))
          checkAnswer(sql(s"SELECT try_to_file('$missing')"), Row(null))
        }
      }
    }
  }

  test("a directory and an invalid path fail TO_FILE and give NULL for TRY_TO_FILE") {
    withTempDir { dir =>
      Seq(dir.getAbsolutePath, "").foreach { p =>
        val e = toFileError(sql(s"SELECT to_file('$p')").collect())
        assert(e.getCondition === "TO_FILE_ERROR.FAILED_TO_READ_FILE")
        assert(e.getSqlState === "58030")
        assert(e.getMessageParameters.get("path") === p)
        checkAnswer(sql(s"SELECT try_to_file('$p')"), Row(null))
      }
    }
  }

  test("a lookup that the file system denies fails as unauthorized") {
    withTempDir { dir =>
      val file = writeFile(dir, "a.txt", "abc")
      val p = "denied://" + file.getAbsolutePath
      withSQLConf("fs.denied.impl" -> classOf[FileTypeToFileSuite.DenyingFileSystem].getName) {
        checkError(
          exception = toFileError(sql(s"SELECT to_file('$p')").collect()),
          condition = "TO_FILE_AUTHORIZATION_ERROR.READ_UNAUTHORIZED",
          sqlState = Some("42501"),
          parameters = Map("path" -> p))
        checkAnswer(sql(s"SELECT try_to_file('$p')"), Row(null))
      }
    }
  }

  test("a filter is pushed below TO_FILE, so no metadata is looked up for the rows it drops") {
    withTempDir { dir =>
      val a = writeFile(dir, "a.txt", "abc")
      val b = writeFile(dir, "b.txt", "de")
      val missing = new File(dir, "missing.txt")
      withDriverAccessFs {
        withPathsView(
          (1, FileTypeDriverAccessFileSystem.uriOf(a)),
          (2, FileTypeDriverAccessFileSystem.uriOf(b)),
          (3, FileTypeDriverAccessFileSystem.uriOf(missing))) {
          val projected = "SELECT id, to_file(path) AS f FROM paths"
          // The filter on `id` is pushed below the projection: without it, the missing file fails.
          val df = sql(s"SELECT id, f.size FROM ($projected) WHERE id < 3")
          val optimized = df.queryExecution.optimizedPlan
          val toFileProject = optimized.collectFirst {
            case p: Project if p.projectList.exists(_.exists(_.isInstanceOf[ToFile])) => p
          }.getOrElse(fail(s"No TO_FILE projection in $optimized"))
          assert(toFileProject.child.isInstanceOf[Filter], optimized)
          assert(!optimized.exists {
            case Filter(_, child) => child.exists(_ eq toFileProject)
            case _ => false
          }, optimized)
          assertNoDriverAccess()
          // Collected once, as checkAnswer may run the query more than once.
          assert(df.collect().toSet === Set(Row(1, 3L), Row(2, 2L)))
          assert(FileTypeDriverAccessFileSystem.statusLookupsOf(missing) === 0)
          assert(FileTypeDriverAccessFileSystem.statusLookupsOf(a) === 1)
          assertNoDriverAccess()

          // A filter on the value stays above the projection, which looks each file up once.
          FileTypeDriverAccessFileSystem.clear()
          val bySize = sql(s"SELECT id FROM ($projected) WHERE id < 3 AND f.size > 2")
          assert(bySize.collect().toSeq === Seq(Row(1)))
          assert(FileTypeDriverAccessFileSystem.statusLookupsOf(a) === 1)
          assert(FileTypeDriverAccessFileSystem.statusLookupsOf(b) === 1)
          assert(FileTypeDriverAccessFileSystem.statusLookupsOf(missing) === 0)

          // A filter that comes before TO_FILE in the same condition keeps it from the rows that
          // it drops.
          FileTypeDriverAccessFileSystem.clear()
          assert(sql("SELECT id FROM paths WHERE id < 3 AND to_file(path).size > 2").collect()
            .toSeq === Seq(Row(1)))
          assert(FileTypeDriverAccessFileSystem.statusLookupsOf(missing) === 0)
          assertNoDriverAccess()

          // TRY_TO_FILE gives NULL for the missing file, and the filter keeps only its row.
          checkAnswer(
            sql("SELECT id FROM (SELECT id, try_to_file(path) AS f FROM paths) " +
              "WHERE f IS NULL"),
            Row(3))
          assertNoDriverAccess()
        }
      }
    }
  }

  for ((toFile, cached) <- Seq(("to_file", false), ("try_to_file", true))) {
    test(s"a projected $toFile join key does not create a bloom filter (cached = $cached)") {
      withSQLConf(
          SQLConf.FILE_TYPE_ENABLED.key -> "true",
          SQLConf.RUNTIME_BLOOM_FILTER_ENABLED.key -> "true",
          SQLConf.RUNTIME_BLOOM_FILTER_PER_PARTITION_ENABLED.key -> "false",
          SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD.key -> "0",
          SQLConf.RUNTIME_BLOOM_FILTER_CREATION_SIDE_THRESHOLD.key -> "10MB",
          SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
          SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
          SQLConf.SHUFFLE_PARTITIONS.key -> "2") {
        withTempDir { dir =>
          val kept = writeFile(dir, "kept.txt", "abc")
          val dropped = writeFile(dir, "dropped.txt", "de")
          withDriverAccessFs {
            withPathsView(
                (1, FileTypeDriverAccessFileSystem.uriOf(kept)),
                (2, FileTypeDriverAccessFileSystem.uriOf(dropped))) {
              val paths = spark.table("paths")
              if (cached) paths.cache().count()
              try {
                def join(key: String): DataFrame = sql(
                  s"SELECT r.id FROM (SELECT $key AS k FROM paths WHERE id = 1) l " +
                    "LEFT OUTER JOIN range(4) r ON l.k = r.id")
                def hasBloomFilter(plan: LogicalPlan): Boolean = plan.exists { p =>
                  p.expressions.exists(_.exists(_.isInstanceOf[BloomFilterMightContain]))
                }
                val control = join("CAST(length(path) AS BIGINT)").queryExecution.optimizedPlan
                assert(hasBloomFilter(control), control)

                val df = join(s"$toFile(path).size")
                val optimized = df.queryExecution.optimizedPlan
                assert(df.collect().toSeq === Seq(Row(3L)))
                assert(FileTypeDriverAccessFileSystem.statusLookupsOf(kept) === 1, optimized)
                assert(FileTypeDriverAccessFileSystem.statusLookupsOf(dropped) === 0)
                assert(!hasBloomFilter(optimized), optimized)
                assertNoDriverAccess()
              } finally {
                if (cached) paths.unpersist(blocking = true)
              }
            }
          }
        }
      }
    }
  }

  test("no metadata is looked up while the query is planned") {
    withTempDir { dir =>
      val a = writeFile(dir, "a.txt", "abc")
      val missing = new File(dir, "missing.txt")
      val aUri = FileTypeDriverAccessFileSystem.uriOf(a)
      val missingUri = FileTypeDriverAccessFileSystem.uriOf(missing)
      withDriverAccessFs {
        def checkPlannedWithoutLookup(df: => DataFrame): Unit = {
          val qe = df.queryExecution
          qe.optimizedPlan
          qe.executedPlan
          assert(qe.explainString(ExtendedMode).contains("to_file("))
          assert(toFilesIn(qe.optimizedPlan).nonEmpty, qe.optimizedPlan)
          assertNoDriverAccess()
        }
        // A literal path, a local relation of paths and a VALUES cell are not evaluated by the
        // planner.
        val literal = sql(s"SELECT to_file('$missingUri')")
        checkPlannedWithoutLookup(literal)
        val local = Seq(missingUri).toDF("p").selectExpr("to_file(p) AS f")
        checkPlannedWithoutLookup(local)
        assert(local.queryExecution.optimizedPlan.exists(_.isInstanceOf[LocalRelation]))
        val values = sql(s"SELECT * FROM VALUES (to_file('$missingUri')) AS v(f)")
        checkPlannedWithoutLookup(values)
        Seq(literal, local, values).foreach { df =>
          assert(toFileError(df.collect()).getCondition === "TO_FILE_ERROR.FILE_NOT_EXISTS")
        }
        assertNoDriverAccess()
        checkAnswer(Seq(aUri).toDF("p").selectExpr("to_file(p).size"), Row(3L))
        checkAnswer(sql(s"SELECT f.size FROM VALUES (to_file('$aUri')) AS v(f)"), Row(3L))
        assertNoDriverAccess()

        // A partition filter that looks up a file does not prune partitions.
        withTable("pt") {
          sql("CREATE TABLE pt (id INT, p STRING) USING parquet PARTITIONED BY (p)")
          sql("INSERT INTO pt VALUES (1, 'a.txt'), (2, 'missing.txt')")
          val prefix = FileTypeDriverAccessFileSystem.uriOf(dir) + "/"
          val filter = s"try_to_file(concat('$prefix', p)) IS NULL"
          // A table of a file source in the session catalog reads through the V1 file source.
          val df = sql(s"SELECT id FROM pt WHERE $filter")
          checkPlannedWithoutLookup(df)
          checkAnswer(df, Row(2))
          assertNoDriverAccess()
          // A V2 file scan, which a read through the DataFrameReader gets when parquet is not a
          // V1 source, pushes its partition filters in FileScanBuilder.
          withTempPath { path =>
            sql("SELECT id, p FROM pt").write.partitionBy("p").parquet(path.getCanonicalPath)
            withSQLConf(SQLConf.USE_V1_SOURCE_LIST.key -> "") {
              val v2 = spark.read.parquet(path.getCanonicalPath).where(filter).select("id")
              assert(collect(v2.queryExecution.executedPlan) {
                case b: BatchScanExec => b
              }.nonEmpty)
              checkPlannedWithoutLookup(v2)
              checkAnswer(v2, Row(2))
              assertNoDriverAccess()
            }
          }
        }
      }
    }
  }

  test("the Hadoop configuration of the session is bound") {
    withTempDir { dir =>
      val p = writeFile(dir, "a.txt", "abc").getAbsolutePath
      val df = sql(s"SELECT to_file('$p'), try_to_file('$p'), CAST(to_file('$p') AS STRING)")
      val analyzed = df.queryExecution.analyzed
      val storageExpressions = analyzed.expressions.flatMap(_.collect {
        case e: FileStorageExpression => e
      })
      assert(storageExpressions.size === 4)
      assert(storageExpressions.forall(_.hadoopConf.isDefined), analyzed)
      // One broadcast serves the plan of the analysis.
      assert(storageExpressions.map(_.hadoopConf.get.id).distinct.size === 1)
      // Plans that differ in the broadcast only are the same plan.
      storageExpressions.foreach {
        case t: ToFile => assert(t.canonicalized === t.copy(hadoopConf = None).canonicalized)
        case t: TryToFile => assert(t.canonicalized === t.copy(hadoopConf = None).canonicalized)
        case _ =>
      }
      assert(storageExpressions.count(e => e.isInstanceOf[ToFile]) === 2)
      assert(storageExpressions.count(e => e.isInstanceOf[TryToFile]) === 1)
      assert(storageExpressions.exists(_.isInstanceOf[LoadFileContent]))
      assert(df.collect().head.getString(2) === "abc")
    }
  }

  test("a FILE from TO_FILE is written to a FILE EXTERNAL column, not to a new column") {
    withTempDir { dir =>
      val a = writeFile(dir, "a.txt", "abc").getAbsolutePath
      withTable("files", "ctas") {
        sql("CREATE TABLE files (id INT, f FILE EXTERNAL) USING parquet")
        sql(s"INSERT INTO files SELECT 1, to_file('$a') UNION ALL SELECT 2, try_to_file(NULL)")
        checkAnswer(
          sql("SELECT id, f.uri, f.size, CAST(f AS STRING) FROM files"),
          Seq(Row(1, a, 3L, "abc"), Row(2, null, null, null)))
        val e = intercept[AnalysisException] {
          sql(s"CREATE TABLE ctas USING parquet AS SELECT to_file('$a') AS f")
        }
        assert(e.getCondition === "FILE_TYPE_UNKNOWN_WRITE", e.getMessage)
      }
    }
  }

  test("the fixed-point and single-pass analyzers, and each code generation mode") {
    withTempDir { dir =>
      val a = writeFile(dir, "a.txt", "abc").getAbsolutePath
      val missing = new File(dir, "missing.txt").getAbsolutePath
      val query = s"SELECT to_file('$a').size AS s, try_to_file('$missing') AS t"
      val analyzers = Seq(
        Seq(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false"),
        Seq(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "true"),
        Seq(SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "true"))
      analyzers.foreach { confs =>
        withSQLConf(confs: _*) {
          withClue(s"$confs: ") {
            val df = sql(query)
            assert(df.schema === new StructType().add("s", LongType).add("t", FileType()))
            // checkAnswer needs operators that the single-pass analyzer does not support yet.
            assert(df.collect().toSeq === Seq(Row(3L, null)))
          }
        }
      }
      withPathsView((1, a), (2, missing)) {
        val modes = CodegenObjectFactoryMode.values.filter(_ != CodegenObjectFactoryMode.FALLBACK)
        for (mode <- modes; wholeStage <- Seq("true", "false"); aqe <- Seq("true", "false")) {
          withSQLConf(
              SQLConf.CODEGEN_FACTORY_MODE.key -> mode.toString,
              SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage,
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> aqe) {
            withClue(s"$mode, whole-stage $wholeStage, AQE $aqe: ") {
              checkAnswer(
                sql("SELECT id, try_to_file(path).size FROM paths"),
                Seq(Row(1, 3L), Row(2, null)))
              checkAnswer(sql("SELECT id, to_file(path).size FROM paths WHERE id = 1"),
                Row(1, 3L))
            }
          }
        }
      }
    }
  }

  test("the FILE type disabled") {
    withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "false") {
      Seq("to_file", "try_to_file").foreach { f =>
        checkError(
          exception = intercept[AnalysisException](sql(s"SELECT $f('/x')")),
          condition = "UNSUPPORTED_FILE_TYPE",
          parameters = Map.empty)
      }
    }
  }

  test("FILE write builtins and temporary functions in both analyzers") {
    Seq(false, true).foreach { singlePass =>
      withSQLConf(
          SQLConf.FILE_TYPE_ENABLED.key -> "false",
          SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
          SQLConf.PATH_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        Seq("create_file", "copy_file", "try_copy_file").foreach { name =>
          try {
            sql(s"CREATE TEMPORARY FUNCTION $name(s STRING) RETURNS STRING RETURN s")
            checkAnswer(sql(s"SELECT $name('temp')"), Row("temp"))
            withSQLConf(
                SQLConf.FILE_TYPE_ENABLED.key -> "true",
                SQLConf.FILE_TYPE_RESTRICT_WRITE_FUNCTIONS_TO_DML.key -> "false") {
              val args = if (name == "create_file") "'x', '/tmp/out'"
                else "to_file('/no/such/file'), '/tmp/out'"
              checkAnswer(sql(s"SELECT typeof($name($args)), system.session.$name('temp')"),
                Row("file external", "temp"))
            }
          } finally {
            sql(s"DROP TEMPORARY FUNCTION IF EXISTS $name")
          }
        }
      }
    }
  }

  test("disabled FILE write builtins preserve user function resolution and qualification") {
    Seq(false, true).foreach { singlePass =>
      withSQLConf(
          SQLConf.FILE_TYPE_ENABLED.key -> "false",
          SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
          SQLConf.PATH_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        Seq("create_file", "copy_file", "try_copy_file").foreach { name =>
          try {
            assert(sql(s"SHOW SYSTEM FUNCTIONS LIKE '$name'").collect().isEmpty)
            assert(sql(s"SHOW FUNCTIONS LIKE '$name'").collect().isEmpty)
            assert(intercept[AnalysisException](sql(s"DESCRIBE FUNCTION $name"))
              .getCondition == "UNRESOLVED_ROUTINE")
            Seq(name, s"system.builtin.$name").foreach { call =>
              assert(intercept[AnalysisException](sql(s"SELECT $call('x')"))
                .getCondition == "UNSUPPORTED_FILE_TYPE")
            }
            sql(s"CREATE FUNCTION default.$name(s STRING) RETURNS STRING RETURN s")
            sql(s"CREATE VIEW default.file_write_fn_view AS SELECT $name('view') AS value")
            sql(s"CREATE TEMPORARY FUNCTION $name(s STRING) RETURNS STRING RETURN s")
            checkAnswer(sql(s"SELECT $name('temp')"), Row("temp"))
            withSQLConf(
                SQLConf.FILE_TYPE_ENABLED.key -> "true",
                SQLConf.FILE_TYPE_RESTRICT_WRITE_FUNCTIONS_TO_DML.key -> "false") {
              val args = if (name == "create_file") "'x', '/tmp/out'"
                else "to_file('/no/such/file'), '/tmp/out'"
              checkAnswer(sql(s"SELECT typeof($name($args)), system.session.$name('temp')"),
                Row("file external", "temp"))
              assert(sql(s"SHOW SYSTEM FUNCTIONS LIKE '$name'").collect().nonEmpty)
              assert(sql(s"DESCRIBE FUNCTION system.builtin.$name").collect().nonEmpty)
              checkAnswer(sql("SELECT value FROM default.file_write_fn_view"), Row("view"))
            }
          } finally {
            sql("DROP VIEW IF EXISTS default.file_write_fn_view")
            sql(s"DROP TEMPORARY FUNCTION IF EXISTS $name")
            sql(s"DROP FUNCTION IF EXISTS default.$name")
          }
        }
      }
    }
  }

  test("disabled FILE builtins preserve user function resolution") {
    Seq(false, true).foreach { tentative =>
      withSQLConf(
          SQLConf.FILE_TYPE_ENABLED.key -> "false",
          SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
          SQLConf.PATH_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> tentative.toString,
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        Seq("to_file", "try_to_file").foreach { name =>
          try {
            assert(sql(s"SHOW SYSTEM FUNCTIONS LIKE '$name'").collect().isEmpty)
            assert(sql(s"SHOW FUNCTIONS LIKE '$name'").collect().isEmpty)
            assert(intercept[AnalysisException](sql(s"DESCRIBE FUNCTION $name"))
              .getCondition == "UNRESOLVED_ROUTINE")
            Seq(name, s"system.builtin.$name").foreach { call =>
              assert(intercept[AnalysisException](sql(s"SELECT $call('/x')"))
                .getCondition == "UNSUPPORTED_FILE_TYPE")
            }
            sql(s"CREATE FUNCTION default.$name(s STRING) RETURNS STRING RETURN s")
            assert(sql(s"SELECT $name('persistent')").collect().toSeq == Seq(Row("persistent")))
            sql(s"CREATE TEMPORARY FUNCTION $name(s STRING) RETURNS STRING RETURN s")
            assert(sql(s"SELECT $name('temp')").collect().toSeq == Seq(Row("temp")))
            assert(sql(s"DESCRIBE FUNCTION $name").collect().nonEmpty)
            withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
              assert(sql(s"SELECT typeof($name('/x')), system.session.$name('temp')")
                .collect().toSeq == Seq(Row("file", "temp")))
              assert(sql(s"SHOW SYSTEM FUNCTIONS LIKE '$name'").collect().nonEmpty)
              assert(sql(s"DESCRIBE FUNCTION system.builtin.$name").collect().nonEmpty)
            }
            sql(s"DROP TEMPORARY FUNCTION $name")
            sql(s"CREATE TEMPORARY FUNCTION $name(s STRING) RETURNS TABLE(x STRING) " +
              "RETURN SELECT s")
            assert(sql(s"SELECT * FROM $name('table')").collect().toSeq == Seq(Row("table")))
          } finally {
            sql(s"DROP TEMPORARY FUNCTION IF EXISTS $name")
            sql(s"DROP FUNCTION IF EXISTS default.$name")
          }
          withSQLConf(SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "first") {
            try {
              sql(s"CREATE TEMPORARY FUNCTION $name(s STRING) RETURNS STRING RETURN s")
              assert(sql(s"SELECT $name('first')").collect().toSeq == Seq(Row("first")))
            } finally {
              sql(s"DROP TEMPORARY FUNCTION IF EXISTS $name")
            }
          }
        }
      }
    }
  }

  test("FILE builtin gating in both analyzers") {
    Seq(false, true).foreach { singlePass =>
      withSQLConf(
          SQLConf.FILE_TYPE_ENABLED.key -> "false",
          SQLConf.SESSION_FUNCTION_RESOLUTION_ORDER.key -> "second",
          SQLConf.PATH_ENABLED.key -> "false",
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED.key -> singlePass.toString,
          SQLConf.ANALYZER_SINGLE_PASS_RESOLVER_ENABLED_TENTATIVELY.key -> "false",
          SQLConf.ANALYZER_DUAL_RUN_LEGACY_AND_SINGLE_PASS_RESOLVER.key -> "false") {
        val registry = spark.sessionState.functionRegistry
        val upper = FunctionRegistry.builtinFunctionIdentifier("upper")
        Seq("to_file", "try_to_file").foreach { name =>
          val temp = FunctionIdentifier(name, Some("session"), Some("system"))
          // Use a supported expression as a temporary function so the single-pass analyzer can
          // resolve it directly; SQL and Scala UDFs currently fall back to the legacy analyzer.
          registry.registerFunction(temp, registry.lookupFunction(upper).get,
            registry.lookupFunctionBuilder(upper).get)
          try {
            assert(sql(s"SELECT $name('user')").collect().toSeq == Seq(Row("USER")))
            withSQLConf(SQLConf.FILE_TYPE_ENABLED.key -> "true") {
              assert(sql(s"SELECT typeof($name('/x')), " +
                s"typeof(system.builtin.$name('/x'))").collect().toSeq ==
                Seq(Row("file", "file")))
            }
          } finally {
            registry.dropFunction(temp)
          }
          Seq(name, s"system.builtin.$name").foreach { call =>
            assert(intercept[AnalysisException](sql(s"SELECT $call('/x')"))
              .getCondition == "UNSUPPORTED_FILE_TYPE")
          }
        }
      }
    }
  }

  test("an argument that is not a STRING") {
    checkError(
      exception = intercept[AnalysisException](sql("SELECT to_file(1)")),
      condition = "DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE",
      parameters = Map(
        "sqlExpr" -> "\"to_file(1)\"",
        "paramIndex" -> "first",
        "requiredType" -> "\"STRING\"",
        "inputSql" -> "\"1\"",
        "inputType" -> "\"INT\""),
      queryContext = Array(ExpectedContext("to_file(1)", 7, 16)))
  }

  test("streaming: TO_FILE and TRY_TO_FILE in a micro-batch query") {
    withTempDir { dir =>
      val a = writeFile(dir, "a.txt", "abc").getAbsolutePath
      val missing = new File(dir, "missing.txt").getAbsolutePath
      val tryData = MemoryStream[String]
      testStream(tryData.toDF().selectExpr("try_to_file(value).size AS s"))(
        AddData(tryData, a, missing),
        CheckAnswer(Row(3L), Row(null)))
      val data = MemoryStream[String]
      testStream(data.toDF().selectExpr("to_file(value).size AS s"))(
        AddData(data, a),
        CheckAnswer(Row(3L)),
        // The next batch fails, as the file does not exist.
        AddData(data, missing),
        ExpectFailure[SparkRuntimeException] { e =>
          assert(e.asInstanceOf[SparkRuntimeException].getCondition ===
            "TO_FILE_ERROR.FILE_NOT_EXISTS")
        })
    }
  }
}

object FileTypeToFileSuite {

  /** A local file system for the scheme `denied` that refuses to look up a status. */
  class DenyingFileSystem extends RawLocalFileSystem {
    override def getUri: URI = URI.create("denied:///")

    override def getFileStatus(path: Path): FileStatus =
      throw new AccessDeniedException(path.toString)
  }
}
