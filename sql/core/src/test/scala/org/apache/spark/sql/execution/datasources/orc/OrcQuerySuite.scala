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

package org.apache.spark.sql.execution.datasources.orc

import java.io.File
import java.nio.charset.StandardCharsets
import java.sql.Timestamp
import java.time.{LocalDateTime, ZoneOffset}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.io.IntWritable
import org.apache.hadoop.mapreduce.{JobID, TaskAttemptID, TaskID, TaskType}
import org.apache.hadoop.mapreduce.lib.input.FileSplit
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl
import org.apache.orc.{OrcConf, OrcFile}
import org.apache.orc.OrcConf.COMPRESS
import org.apache.orc.mapred.OrcStruct
import org.apache.orc.mapreduce.OrcInputFormat

import org.apache.spark.{SparkConf, SparkException}
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils
import org.apache.spark.sql.catalyst.util.TimestampNanosTestUtils.foreachNanosPrecision
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation, RecordReaderIterator}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.util.Utils
import org.apache.spark.util.collection.Utils.createArray

case class AllDataTypesWithNonPrimitiveType(
    stringField: String,
    intField: Int,
    longField: Long,
    floatField: Float,
    doubleField: Double,
    shortField: Short,
    byteField: Byte,
    booleanField: Boolean,
    array: Seq[Int],
    arrayContainsNull: Seq[Option[Int]],
    map: Map[Int, Long],
    mapValueContainsNull: Map[Int, Option[Long]],
    data: (Seq[Int], (Int, String)))

case class BinaryData(binaryData: Array[Byte])

case class Contact(name: String, phone: String)

case class Person(name: String, age: Int, contacts: Seq[Contact])

abstract class OrcQueryTest extends OrcTest {
  import testImplicits._

  test("OBJECT nested nullable rows use ORC struct writer and deserializer") {
    val innerObject = SqlObjectType(Array(StructField("leaf", IntegerType)))
    val outerObject = SqlObjectType(Array(StructField("nested", innerObject)))
    val objectSchema = StructType(Seq(StructField("outer", outerObject)))
    val rows = Seq(
      InternalRow(null),
      InternalRow(InternalRow(null)),
      InternalRow(InternalRow(InternalRow(null))),
      InternalRow(InternalRow(InternalRow(7))))
    val expected = Seq(
      Row(null),
      Row(Row(null)),
      Row(Row(Row(null))),
      Row(Row(Row(7))))

    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      val serializer = new OrcSerializer(objectSchema)
      val deserializer = new OrcDeserializer(objectSchema, Array(0))

      rows.zip(expected).foreach { case (row, expectedRow) =>
        val serialized = serializer.serialize(row)
        assert(serialized.getSchema.toString ===
          "struct<outer:struct<nested:struct<leaf:int>>>")
        if (expectedRow.isNullAt(0)) {
          assert(serialized.getFieldValue(0) === null)
        } else {
          val outer = serialized.getFieldValue(0).asInstanceOf[OrcStruct]
          val expectedOuter = expectedRow.getStruct(0)
          if (expectedOuter.isNullAt(0)) {
            assert(outer.getFieldValue(0) === null)
          } else {
            val nested = outer.getFieldValue(0).asInstanceOf[OrcStruct]
            val expectedNested = expectedOuter.getStruct(0)
            if (expectedNested.isNullAt(0)) {
              assert(nested.getFieldValue(0) === null)
            } else {
              assert(nested.getFieldValue(0).asInstanceOf[IntWritable].get === 7)
            }
          }
        }

        val materialized = deserializer.deserialize(serialized)
        val actual = Row(if (materialized.isNullAt(0)) null else {
          val outer = materialized.getStruct(0, 1)
          Row(if (outer.isNullAt(0)) null else {
            val nested = outer.getStruct(0, 1)
            Row(if (nested.isNullAt(0)) null else nested.getInt(0))
          })
        })
        assert(actual === expectedRow)
      }
    }
  }

  test("OBJECT in ARRAY and MAP round-trip through ORC serializer and deserializer") {
    val obj = SqlObjectType(Array(StructField("leaf", IntegerType)))
    val schema = StructType(Seq(
      StructField("arr", ArrayType(obj)),
      StructField("mp", MapType(StringType, obj))))
    val row = InternalRow(
      new org.apache.spark.sql.catalyst.util.GenericArrayData(
        Array[Any](InternalRow(1), null)),
      org.apache.spark.sql.catalyst.util.ArrayBasedMapData(
        Array[Any](org.apache.spark.unsafe.types.UTF8String.fromString("k"),
          org.apache.spark.unsafe.types.UTF8String.fromString("n")),
        Array[Any](InternalRow(2), null)))

    val serializer = new OrcSerializer(schema)
    val deserializer = new OrcDeserializer(schema, Array(0, 1))
    val serialized = serializer.serialize(row)
    assert(serialized.getSchema.toString ===
      "struct<arr:array<struct<leaf:int>>,mp:map<string,struct<leaf:int>>>")

    val materialized = deserializer.deserialize(serialized)
    val arr = materialized.getArray(0)
    assert(arr.numElements() === 2)
    assert(arr.getStruct(0, 1).getInt(0) === 1)
    assert(arr.isNullAt(1))

    val mp = materialized.getMap(1)
    assert(mp.numElements() === 2)
    val entries = (0 until mp.numElements()).map { i =>
      val k = mp.keyArray().getUTF8String(i).toString
      val v = if (mp.valueArray().isNullAt(i)) None
        else Some(mp.valueArray().getStruct(i, 1).getInt(0))
      k -> v
    }.toMap
    assert(entries === Map("k" -> Some(2), "n" -> None))
  }

  test("OBJECT schema conversion and CHAR/VARCHAR rewrite use ORC STRUCT groups") {
    val nestedObject = SqlObjectType(Array(StructField("leaf", IntegerType)))
    val outerObject = SqlObjectType(Array(
      StructField("nested", nestedObject),
      StructField("char_leaf", CharType(5)),
      StructField("varchar_leaf", VarcharType(10))))
    val requestedSchema = StructType(Seq(StructField("outer", outerObject)))

    assert(OrcUtils.getOrcSchemaString(requestedSchema) ===
      "struct<`outer`:struct<`nested`:struct<`leaf`:int>,`char_leaf`:char(5)," +
        "`varchar_leaf`:varchar(10)>>")
    assert(OrcUtils.orcTypeDescription(requestedSchema).toString ===
      "struct<outer:struct<nested:struct<leaf:int>,char_leaf:string,varchar_leaf:string>>")

    val rewriteMethod = OrcUtils.getClass.getDeclaredMethod(
      "orcReadSchemaWithoutCharVarchar", classOf[DataType])
    rewriteMethod.setAccessible(true)
    val rewritten = rewriteMethod.invoke(OrcUtils, requestedSchema).asInstanceOf[StructType]
    val rewrittenOuter = rewritten("outer").dataType.asInstanceOf[SqlObjectType]
    assert(rewrittenOuter.fields.find(_.name == "nested").get.dataType
      .isInstanceOf[SqlObjectType])
    assert(rewrittenOuter.fields.find(_.name == "char_leaf").get.dataType === StringType)
    assert(rewrittenOuter.fields.find(_.name == "varchar_leaf").get.dataType === StringType)

    val conf = new Configuration()
    assert(OrcUtils.orcResultSchemaString(
      canPruneCols = true,
      requestedSchema,
      requestedSchema,
      StructType(Nil),
      conf) ===
      "struct<`outer`:struct<`nested`:struct<`leaf`:int>,`char_leaf`:string," +
        "`varchar_leaf`:string>>")
  }

  test("unrequested ORC footer inference remains STRUCT") {
    val innerStruct = StructType(Seq(StructField("leaf", IntegerType)))
    val outerStruct = StructType(Seq(StructField("nested", innerStruct)))
    val structSchema = StructType(Seq(StructField("outer", outerStruct)))
    val data = Seq(Row(Row(Row(7))))

    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
      withTempPath { dir =>
        spark.createDataFrame(sparkContext.parallelize(data), structSchema)
          .write.orc(dir.getCanonicalPath)
        val inferred = spark.read.orc(dir.getCanonicalPath).schema
        assert(inferred === structSchema)
        val inferredOuter = inferred("outer").dataType.asInstanceOf[StructType]
        assert(inferredOuter("nested").dataType.isInstanceOf[StructType])
      }
    }
  }

  test("STRUCT ORC behavior is unchanged when OBJECT is disabled") {
    val innerStruct = StructType(Seq(StructField("leaf", IntegerType)))
    val outerStruct = StructType(Seq(StructField("nested", innerStruct)))
    val structSchema = StructType(Seq(StructField("outer", outerStruct)))
    val expected = Seq(
      Row(null),
      Row(Row(null)),
      Row(Row(Row(null))),
      Row(Row(Row(7))))

    withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
      withTempPath { dir =>
        spark.createDataFrame(sparkContext.parallelize(expected), structSchema)
          .write.orc(dir.getCanonicalPath)
        withAllNativeOrcReaders {
          val result = spark.read.schema(structSchema).orc(dir.getCanonicalPath)
          assert(result.schema === structSchema)
          checkAnswer(result, expected)
        }
      }
    }
  }

  test("Read/write All Types") {
    val data = (0 to 255).map { i =>
      (s"$i", i, i.toLong, i.toFloat, i.toDouble, i.toShort, i.toByte, i % 2 == 0)
    }

    withOrcFile(data) { file =>
      checkAnswer(
        spark.read.orc(file),
        data.toDF().collect())
    }
  }

  test("Read/write binary data") {
    withOrcFile(BinaryData("test".getBytes(StandardCharsets.UTF_8)) :: Nil) { file =>
      val bytes = spark.read.orc(file).head().getAs[Array[Byte]](0)
      assert(new String(bytes, StandardCharsets.UTF_8) === "test")
    }
  }

  test("Read/write all types with non-primitive type") {
    val data: Seq[AllDataTypesWithNonPrimitiveType] = (0 to 255).map { i =>
      AllDataTypesWithNonPrimitiveType(
        s"$i", i, i.toLong, i.toFloat, i.toDouble, i.toShort, i.toByte, i % 2 == 0,
        0 until i,
        (0 until i).map(Option(_).filter(_ % 3 == 0)),
        (0 until i).map(i => i -> i.toLong).toMap,
        (0 until i).map(i => i -> Option(i.toLong)).toMap + (i -> None),
        (0 until i, (i, s"$i")))
    }

    withOrcFile(data) { file =>
      checkAnswer(
        spark.read.orc(file),
        data.toDF().collect())
    }
  }

  test("Read/write UserDefinedType") {
    withTempPath { path =>
      val data = Seq((1, new TestUDT.MyDenseVector(Array(0.25, 2.25, 4.25))))
      val udtDF = data.toDF("id", "vectors")
      udtDF.write.orc(path.getAbsolutePath)
      val readBack = spark.read.schema(udtDF.schema).orc(path.getAbsolutePath)
      checkAnswer(udtDF, readBack)
    }
  }

  test("Creating case class RDD table") {
    val data = (1 to 100).map(i => (i, s"val_$i"))
    sparkContext.parallelize(data).toDF().createOrReplaceTempView("t")
    withTempView("t") {
      checkAnswer(sql("SELECT * FROM t"), data.toDF().collect())
    }
  }

  test("Simple selection form ORC table") {
    val data = (1 to 10).map { i =>
      Person(s"name_$i", i, (0 to 1).map { m => Contact(s"contact_$m", s"phone_$m") })
    }

    withOrcTable(data, "t") {
      // ppd:
      // leaf-0 = (LESS_THAN_EQUALS age 5)
      // expr = leaf-0
      assert(sql("SELECT name FROM t WHERE age <= 5").count() === 5)

      // ppd:
      // leaf-0 = (LESS_THAN_EQUALS age 5)
      // expr = (not leaf-0)
      assertResult(10) {
        sql("SELECT name, contacts FROM t where age > 5")
          .rdd
          .flatMap(_.getAs[scala.collection.Seq[_]]("contacts"))
          .count()
      }

      // ppd:
      // leaf-0 = (LESS_THAN_EQUALS age 5)
      // leaf-1 = (LESS_THAN age 8)
      // expr = (and (not leaf-0) leaf-1)
      {
        val df = sql("SELECT name, contacts FROM t WHERE age > 5 AND age < 8")
        assert(df.count() === 2)
        assertResult(4) {
          df.rdd.flatMap(_.getAs[scala.collection.Seq[_]]("contacts")).count()
        }
      }

      // ppd:
      // leaf-0 = (LESS_THAN age 2)
      // leaf-1 = (LESS_THAN_EQUALS age 8)
      // expr = (or leaf-0 (not leaf-1))
      {
        val df = sql("SELECT name, contacts FROM t WHERE age < 2 OR age > 8")
        assert(df.count() === 3)
        assertResult(6) {
          df.rdd.flatMap(_.getAs[scala.collection.Seq[_]]("contacts")).count()
        }
      }
    }
  }

  test("save and load case class RDD with `None`s as orc") {
    val data = (
      Option.empty[Int],
      Option.empty[Long],
      Option.empty[Float],
      Option.empty[Double],
      Option.empty[Boolean]
    ) :: Nil

    withOrcFile(data) { file =>
      checkAnswer(
        spark.read.orc(file),
        Row(Seq.fill(5)(null): _*))
    }
  }

  test("SPARK-16610: Respect orc.compress (i.e., OrcConf.COMPRESS) when compression is unset") {
    // Respect `orc.compress` (i.e., OrcConf.COMPRESS).
    withTempPath { file =>
      spark.range(0, 10).write
        .option(COMPRESS.getAttribute, OrcCompressionCodec.ZLIB.name())
        .orc(file.getCanonicalPath)

      val maybeOrcFile = file.listFiles().find(_.getName.endsWith(".zlib.orc"))
      assert(maybeOrcFile.isDefined)

      val orcFilePath = new Path(maybeOrcFile.get.getAbsolutePath)
      val conf = OrcFile.readerOptions(new Configuration())
      Utils.tryWithResource(OrcFile.createReader(orcFilePath, conf)) { reader =>
        assert(OrcCompressionCodec.ZLIB.name() === reader.getCompressionKind.name)
      }
    }

    // `compression` overrides `orc.compress`.
    withTempPath { file =>
      spark.range(0, 10).write
        .option("compression", OrcCompressionCodec.ZLIB.name())
        .option(COMPRESS.getAttribute, OrcCompressionCodec.SNAPPY.name())
        .orc(file.getCanonicalPath)

      val maybeOrcFile = file.listFiles().find(_.getName.endsWith(".zlib.orc"))
      assert(maybeOrcFile.isDefined)

      val orcFilePath = new Path(maybeOrcFile.get.getAbsolutePath)
      val conf = OrcFile.readerOptions(new Configuration())
      Utils.tryWithResource(OrcFile.createReader(orcFilePath, conf)) { reader =>
        assert(OrcCompressionCodec.ZLIB.name() === reader.getCompressionKind.name)
      }
    }
  }

  test("Compression options for writing to an ORC file (SNAPPY, ZLIB and NONE)") {
    withTempPath { file =>
      spark.range(0, 10).write
        .option("compression", OrcCompressionCodec.ZLIB.name())
        .orc(file.getCanonicalPath)

      val maybeOrcFile = file.listFiles().find(_.getName.endsWith(".zlib.orc"))
      assert(maybeOrcFile.isDefined)

      val orcFilePath = new Path(maybeOrcFile.get.getAbsolutePath)
      val conf = OrcFile.readerOptions(new Configuration())
      Utils.tryWithResource(OrcFile.createReader(orcFilePath, conf)) { reader =>
        assert(OrcCompressionCodec.ZLIB.name() === reader.getCompressionKind.name)
      }
    }

    withTempPath { file =>
      spark.range(0, 10).write
        .option("compression", OrcCompressionCodec.SNAPPY.name())
        .orc(file.getCanonicalPath)

      val maybeOrcFile = file.listFiles().find(_.getName.endsWith(".snappy.orc"))
      assert(maybeOrcFile.isDefined)

      val orcFilePath = new Path(maybeOrcFile.get.getAbsolutePath)
      val conf = OrcFile.readerOptions(new Configuration())
      Utils.tryWithResource(OrcFile.createReader(orcFilePath, conf)) { reader =>
        assert(OrcCompressionCodec.SNAPPY.name() === reader.getCompressionKind.name)
      }
    }

    withTempPath { file =>
      spark.range(0, 10).write
        .option("compression", OrcCompressionCodec.NONE.name())
        .orc(file.getCanonicalPath)

      val maybeOrcFile = file.listFiles().find(_.getName.endsWith(".orc"))
      assert(maybeOrcFile.isDefined)

      val orcFilePath = new Path(maybeOrcFile.get.getAbsolutePath)
      val conf = OrcFile.readerOptions(new Configuration())
      Utils.tryWithResource(OrcFile.createReader(orcFilePath, conf)) { reader =>
        assert(OrcCompressionCodec.NONE.name() === reader.getCompressionKind.name)
      }
    }
  }

  test("simple select queries") {
    withOrcTable((0 until 10).map(i => (i, i.toString)), "t") {
      checkAnswer(
        sql("SELECT `_1` FROM t where t.`_1` > 5"),
        (6 until 10).map(Row.apply(_)))

      checkAnswer(
        sql("SELECT `_1` FROM t as tmp where tmp.`_1` < 5"),
        (0 until 5).map(Row.apply(_)))
    }
  }

  test("appending") {
    val data = (0 until 10).map(i => (i, i.toString))
    spark.createDataFrame(data).toDF("c1", "c2").createOrReplaceTempView("tmp")

    withOrcFile(data) { file =>
      withTempView("t") {
        spark.read.orc(file).createOrReplaceTempView("t")
        checkAnswer(spark.table("t"), data.map(Row.fromTuple))
        sql("INSERT INTO TABLE t SELECT * FROM tmp")
        checkAnswer(spark.table("t"), (data ++ data).map(Row.fromTuple))
      }
    }

    spark.sessionState.catalog.dropTable(
      TableIdentifier("tmp"),
      ignoreIfNotExists = true,
      purge = false)
  }

  test("overwriting") {
    val data = (0 until 10).map(i => (i, i.toString))
    spark.createDataFrame(data).toDF("c1", "c2").createOrReplaceTempView("tmp")
    withOrcTable(data, "t") {
      sql("INSERT OVERWRITE TABLE t SELECT * FROM tmp")
      checkAnswer(spark.table("t"), data.map(Row.fromTuple))
    }
    spark.sessionState.catalog.dropTable(
      TableIdentifier("tmp"),
      ignoreIfNotExists = true,
      purge = false)
  }

  test("self-join") {
    // 4 rows, cells of column 1 of row 2 and row 4 are null
    val data = (1 to 4).map { i =>
      val maybeInt = if (i % 2 == 0) None else Some(i)
      (maybeInt, i.toString)
    }

    withOrcTable(data, "t") {
      val selfJoin = sql("SELECT * FROM t x JOIN t y WHERE x.`_1` = y.`_1`")
      val queryOutput = selfJoin.queryExecution.analyzed.output

      assertResult(4, "Field count mismatches")(queryOutput.size)
      assertResult(2, s"Duplicated expression ID in query plan:\n $selfJoin") {
        queryOutput.filter(_.name == "_1").map(_.exprId).size
      }

      checkAnswer(selfJoin, List(Row(1, "1", 1, "1"), Row(3, "3", 3, "3")))
    }
  }

  test("nested data - struct with array field") {
    val data = (1 to 10).map(i => Tuple1((i, Seq(s"val_$i"))))
    withOrcTable(data, "t") {
      checkAnswer(sql("SELECT `_1`.`_2`[0] FROM t"), data.map {
        case Tuple1((_, Seq(string))) => Row(string)
      })
    }
  }

  test("nested data - array of struct") {
    val data = (1 to 10).map(i => Tuple1(Seq(i -> s"val_$i")))
    withOrcTable(data, "t") {
      checkAnswer(sql("SELECT `_1`[0].`_2` FROM t"), data.map {
        case Tuple1(Seq((_, string))) => Row(string)
      })
    }
  }

  test("columns only referenced by pushed down filters should remain") {
    withOrcTable((1 to 10).map(Tuple1.apply), "t") {
      checkAnswer(sql("SELECT `_1` FROM t WHERE `_1` < 10"), (1 to 9).map(Row.apply(_)))
    }
  }

  test("SPARK-5309 strings stored using dictionary compression in orc") {
    withOrcTable((0 until 1000).map(i => ("same", "run_" + i / 100, 1)), "t") {
      checkAnswer(
        sql("SELECT `_1`, `_2`, SUM(`_3`) FROM t GROUP BY `_1`, `_2`"),
        (0 until 10).map(i => Row("same", "run_" + i, 100)))

      checkAnswer(
        sql("SELECT `_1`, `_2`, SUM(`_3`) FROM t WHERE `_2` = 'run_5' GROUP BY `_1`, `_2`"),
        List(Row("same", "run_5", 100)))
    }
  }

  test("SPARK-9170: Don't implicitly lowercase of user-provided columns") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath

      spark.range(0, 10).select($"id" as "Acol").write.orc(path)
      spark.read.orc(path).schema("Acol")
      intercept[IllegalArgumentException] {
        spark.read.orc(path).schema("acol")
      }
      checkAnswer(spark.read.orc(path).select("acol").sort("acol"),
        (0 until 10).map(Row(_)))
    }
  }

  test("SPARK-10623 Enable ORC PPD") {
    withTempPath { dir =>
      withSQLConf(SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        import testImplicits._
        val path = dir.getCanonicalPath

        // For field "a", the first column has odds integers. This is to check the filtered count
        // when `isNull` is performed. For Field "b", `isNotNull` of ORC file filters rows
        // only when all the values are null (maybe this works differently when the data
        // or query is complicated). So, simply here a column only having `null` is added.
        val data = (0 until 10).map { i =>
          val maybeInt = if (i % 2 == 0) None else Some(i)
          val nullValue: Option[String] = None
          (maybeInt, nullValue)
        }
        // It needs to repartition data so that we can have several ORC files
        // in order to skip stripes in ORC.
        spark.createDataFrame(data).toDF("a", "b").repartition(10).write.orc(path)
        val df = spark.read.orc(path)

        def checkPredicate(pred: Column, answer: Seq[Row]): Unit = {
          val sourceDf = stripSparkFilter(df.where(pred))
          val data = sourceDf.collect().toSet
          val expectedData = answer.toSet

          // When a filter is pushed to ORC, ORC can apply it to rows. So, we can check
          // the number of rows returned from the ORC to make sure our filter pushdown work.
          // A tricky part is, ORC does not process filter rows fully but return some possible
          // results. So, this checks if the number of result is less than the original count
          // of data, and then checks if it contains the expected data.
          assert(
            sourceDf.count() < 10 && expectedData.subsetOf(data),
            s"No data was filtered for predicate: $pred")
        }

        checkPredicate($"a" === 5, List(5).map(Row(_, null)))
        checkPredicate($"a" <=> 5, List(5).map(Row(_, null)))
        checkPredicate($"a" < 5, List(1, 3).map(Row(_, null)))
        checkPredicate($"a" <= 5, List(1, 3, 5).map(Row(_, null)))
        checkPredicate($"a" > 5, List(7, 9).map(Row(_, null)))
        checkPredicate($"a" >= 5, List(5, 7, 9).map(Row(_, null)))
        checkPredicate($"a".isNull, List(null).map(Row(_, null)))
        checkPredicate($"b".isNotNull, List())
        checkPredicate($"a".isin(3, 5, 7), List(3, 5, 7).map(Row(_, null)))
        checkPredicate($"a" > 0 && $"a" < 3, List(1).map(Row(_, null)))
        checkPredicate($"a" < 1 || $"a" > 8, List(9).map(Row(_, null)))
        checkPredicate(!($"a" > 3), List(1, 3).map(Row(_, null)))
        checkPredicate(!($"a" > 0 && $"a" < 3), List(3, 5, 7, 9).map(Row(_, null)))
      }
    }
  }

  test("SPARK-14962 Produce correct results on array type with isnotnull") {
    withSQLConf(SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      val data = (0 until 10).map(i => Tuple1(Array(i)))
      withOrcFile(data) { file =>
        val actual = spark
          .read
          .orc(file)
          .where("_1 is not null")
        val expected = data.toDF()
        checkAnswer(actual, expected)
      }
    }
  }

  test("SPARK-15198 Support for pushing down filters for boolean types") {
    withSQLConf(SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      val data = (0 until 10).map(_ => (true, false))
      withOrcFile(data) { file =>
        val df = spark.read.orc(file).where("_2 == true")
        val actual = stripSparkFilter(df).count()

        // ORC filter should be applied and the total count should be 0.
        assert(actual === 0)
      }
    }
  }

  test("Support for pushing down filters for decimal types") {
    withSQLConf(SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      val data = (0 until 10).map(i => Tuple1(BigDecimal.valueOf(i)))
      checkPredicatePushDown(spark.createDataFrame(data).toDF("a"), 10, "a == 2")
    }
  }

  test("Support for pushing down filters for timestamp types") {
    withSQLConf(SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      val timeString = "2015-08-20 14:57:00"
      val data = (0 until 10).map { i =>
        val milliseconds = Timestamp.valueOf(timeString).getTime + i * 3600
        Tuple1(new Timestamp(milliseconds))
      }
      checkPredicatePushDown(spark.createDataFrame(data).toDF("a"), 10, s"a == '$timeString'")
    }
  }

  test("column nullability and comment - write and then read") {
    val schema = (new StructType)
      .add("cl1", IntegerType, nullable = false, comment = "test")
      .add("cl2", IntegerType, nullable = true)
      .add("cl3", IntegerType, nullable = true)
    val row = Row(3, null, 4)
    val df = spark.createDataFrame(sparkContext.parallelize(row :: Nil), schema)

    val tableName = "tab"
    withTable(tableName) {
      df.write.format("orc").mode("overwrite").saveAsTable(tableName)
      // Verify the DDL command result: DESCRIBE TABLE
      checkAnswer(
        sql(s"desc $tableName").select("col_name", "comment").where($"comment" === "test"),
        Row("cl1", "test") :: Nil)
      // Verify the schema
      val expectedFields = schema.fields.map(f => f.copy(nullable = true))
      assert(spark.table(tableName).schema == schema.copy(fields = expectedFields))
    }
  }

  test("Empty schema does not read data from ORC file") {
    val data = Seq((1, 1), (2, 2))
    withOrcFile(data) { path =>
      val conf = new Configuration()
      conf.set(OrcConf.INCLUDE_COLUMNS.getAttribute, "")
      conf.setBoolean("hive.io.file.read.all.columns", false)

      val orcRecordReader = {
        val file = new File(path).listFiles().find(_.getName.endsWith(".orc")).head
        val split = new FileSplit(new Path(file.toURI), 0, file.length, Array.empty[String])
        val attemptId = new TaskAttemptID(new TaskID(new JobID(), TaskType.MAP, 0), 0)
        val hadoopAttemptContext = new TaskAttemptContextImpl(conf, attemptId)
        val oif = new OrcInputFormat[OrcStruct]
        oif.createRecordReader(split, hadoopAttemptContext)
      }

      val recordsIterator = new RecordReaderIterator[OrcStruct](orcRecordReader)
      try {
        assert(recordsIterator.next().toString == "{null, null}")
      } finally {
        recordsIterator.close()
      }
    }
  }

  test("read from multiple orc input paths") {
    val path1 = Utils.createTempDir()
    val path2 = Utils.createTempDir()
    makeOrcFile((1 to 10).map(Tuple1.apply), path1)
    makeOrcFile((1 to 10).map(Tuple1.apply), path2)
    val df = spark.read.orc(path1.getCanonicalPath, path2.getCanonicalPath)
    assert(df.count() == 20)
  }

  test("Enabling/disabling ignoreCorruptFiles") {
    def testIgnoreCorruptFiles(): Unit = {
      withTempDir { dir =>
        val basePath = dir.getCanonicalPath
        spark.range(1).toDF("a").write.orc(new Path(basePath, "first").toString)
        spark.range(1, 2).toDF("a").write.orc(new Path(basePath, "second").toString)
        spark.range(2, 3).toDF("a").write.json(new Path(basePath, "third").toString)
        val df = spark.read.orc(
          new Path(basePath, "first").toString,
          new Path(basePath, "second").toString,
          new Path(basePath, "third").toString)
        checkAnswer(df, Seq(Row(0), Row(1)))
      }
    }

    def testIgnoreCorruptFilesWithoutSchemaInfer(): Unit = {
      withTempDir { dir =>
        val basePath = dir.getCanonicalPath
        spark.range(1).toDF("a").write.orc(new Path(basePath, "first").toString)
        spark.range(1, 2).toDF("a").write.orc(new Path(basePath, "second").toString)
        spark.range(2, 3).toDF("a").write.json(new Path(basePath, "third").toString)
        val df = spark.read.schema("a long").orc(
          new Path(basePath, "first").toString,
          new Path(basePath, "second").toString,
          new Path(basePath, "third").toString)
        checkAnswer(df, Seq(Row(0), Row(1)))
      }
    }

    def testAllCorruptFiles(): Unit = {
      withTempDir { dir =>
        val basePath = dir.getCanonicalPath
        spark.range(1).toDF("a").write.json(new Path(basePath, "first").toString)
        spark.range(1, 2).toDF("a").write.json(new Path(basePath, "second").toString)
        val df = spark.read.orc(
          new Path(basePath, "first").toString,
          new Path(basePath, "second").toString)
        assert(df.count() == 0)
      }
    }

    def testAllCorruptFilesWithoutSchemaInfer(): Unit = {
      withTempDir { dir =>
        val basePath = dir.getCanonicalPath
        spark.range(1).toDF("a").write.json(new Path(basePath, "first").toString)
        spark.range(1, 2).toDF("a").write.json(new Path(basePath, "second").toString)
        val df = spark.read.schema("a long").orc(
          new Path(basePath, "first").toString,
          new Path(basePath, "second").toString)
        assert(df.count() == 0)
      }
    }

    withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "true") {
      testIgnoreCorruptFiles()
      testIgnoreCorruptFilesWithoutSchemaInfer()
      checkError(
        exception = intercept[AnalysisException] {
          testAllCorruptFiles()
        },
        condition = "UNABLE_TO_INFER_SCHEMA",
        parameters = Map("format" -> "ORC")
      )
      testAllCorruptFilesWithoutSchemaInfer()
    }

    withSQLConf(SQLConf.IGNORE_CORRUPT_FILES.key -> "false") {
      val e1 = intercept[SparkException] {
        testIgnoreCorruptFiles()
      }
      assert(e1.getCondition.startsWith("FAILED_READ_FILE"))
      assert(e1.getCause.getMessage.contains("Malformed ORC file") ||
        // Hive ORC table scan uses a different code path and has one more error stack
        e1.getCause.getCause.getMessage.contains("Malformed ORC file"))
      val e2 = intercept[SparkException] {
        testIgnoreCorruptFilesWithoutSchemaInfer()
      }
      assert(e2.getCondition.startsWith("FAILED_READ_FILE"))
      assert(e2.getCause.getMessage.contains("Malformed ORC file") ||
        // Hive ORC table scan uses a different code path and has one more error stack
        e2.getCause.getCause.getMessage.contains("Malformed ORC file"))
      checkErrorMatchPVals(
        exception = intercept[SparkException] {
          testAllCorruptFiles()
        },
        condition = "FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER",
        parameters = Map("path" -> "file:.*")
      )
      val e4 = intercept[SparkException] {
        testAllCorruptFilesWithoutSchemaInfer()
      }
      assert(e4.getCondition.startsWith("FAILED_READ_FILE"))
      assert(e4.getCause.getMessage.contains("Malformed ORC file") ||
        // Hive ORC table scan uses a different code path and has one more error stack
        e4.getCause.getCause.getMessage.contains("Malformed ORC file"))
    }
  }

  test("SPARK-55857: Enabling/disabling ignoreMissingFiles") {
    def testIgnoreMissingFiles(options: Map[String, String]): Unit = {
      withTempDir { dir =>
        val basePath = dir.getCanonicalPath
        val fs = FileSystem.get(spark.sessionState.newHadoopConf())
        val path1 = new Path(basePath, "first")
        val path2 = new Path(basePath, "second")
        spark.range(1).toDF("a").write.orc(path1.toString)
        spark.range(1, 2).toDF("a").write.orc(path2.toString)
        // Create DataFrame before deleting to capture file references in the query plan,
        // then delete to simulate a race condition between listing and reading.
        val df = spark.read.options(options).orc(path1.toString, path2.toString)
        fs.listStatus(path1)
          .filter(f => f.isFile && !f.getPath.getName.startsWith("_"))
          .foreach(f => fs.delete(f.getPath, false))
        checkAnswer(df, Seq(Row(1)))
      }
    }

    def testIgnoreMissingFilesWithoutSchemaInfer(options: Map[String, String]): Unit = {
      withTempDir { dir =>
        val basePath = dir.getCanonicalPath
        val fs = FileSystem.get(spark.sessionState.newHadoopConf())
        val path1 = new Path(basePath, "first")
        val path2 = new Path(basePath, "second")
        spark.range(1).toDF("a").write.orc(path1.toString)
        spark.range(1, 2).toDF("a").write.orc(path2.toString)
        val df = spark.read.schema("a long").options(options)
          .orc(path1.toString, path2.toString)
        fs.listStatus(path1)
          .filter(f => f.isFile && !f.getPath.getName.startsWith("_"))
          .foreach(f => fs.delete(f.getPath, false))
        checkAnswer(df, Seq(Row(1)))
      }
    }

    // Test ignoreMissingFiles = true
    Seq("SQLConf", "FormatOption").foreach { by =>
      val (sqlConf, options) = by match {
        case "SQLConf" => ("true", Map.empty[String, String])
        // Explicitly set SQLConf to false but still should ignore missing files
        case "FormatOption" => ("false", Map("ignoreMissingFiles" -> "true"))
      }
      withSQLConf(SQLConf.IGNORE_MISSING_FILES.key -> sqlConf) {
        testIgnoreMissingFiles(options)
        testIgnoreMissingFilesWithoutSchemaInfer(options)
      }
    }

    // Test ignoreMissingFiles = false
    Seq("SQLConf", "FormatOption").foreach { by =>
      val (sqlConf, options) = by match {
        case "SQLConf" => ("false", Map.empty[String, String])
        // Explicitly set SQLConf to true but still should not ignore missing files
        case "FormatOption" => ("true", Map("ignoreMissingFiles" -> "false"))
      }
      withSQLConf(SQLConf.IGNORE_MISSING_FILES.key -> sqlConf) {
        checkErrorMatchPVals(
          exception = intercept[SparkException] {
            testIgnoreMissingFiles(options)
          },
          condition = "FAILED_READ_FILE.FILE_NOT_EXIST",
          parameters = Map("path" -> ".*")
        )
      }
    }
  }

  test("SPARK-27160 Predicate pushdown correctness on DecimalType for ORC") {
    withTempPath { dir =>
      withSQLConf(SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> "true") {
        val path = dir.getCanonicalPath
        Seq(BigDecimal(0.1), BigDecimal(0.2), BigDecimal(-0.3))
          .toDF("x").write.orc(path)
        val df = spark.read.orc(path)
        checkAnswer(df.filter("x >= 0.1"), Seq(Row(0.1), Row(0.2)))
        checkAnswer(df.filter("x > 0.1"), Seq(Row(0.2)))
        checkAnswer(df.filter("x <= 0.15"), Seq(Row(0.1), Row(-0.3)))
        checkAnswer(df.filter("x < 0.1"), Seq(Row(-0.3)))
        checkAnswer(df.filter("x == 0.2"), Seq(Row(0.2)))
      }
    }
  }
}

abstract class OrcQuerySuite extends OrcQueryTest with SharedSparkSession {
  import testImplicits._

  test("LZO compression options for writing to an ORC file") {
    withTempPath { file =>
      spark.range(0, 10).write
        .option("compression", OrcCompressionCodec.LZO.name())
        .orc(file.getCanonicalPath)

      val maybeOrcFile = file.listFiles().find(_.getName.endsWith(".lzo.orc"))
      assert(maybeOrcFile.isDefined)

      val orcFilePath = new Path(maybeOrcFile.get.getAbsolutePath)
      val conf = OrcFile.readerOptions(new Configuration())
      Utils.tryWithResource(OrcFile.createReader(orcFilePath, conf)) { reader =>
        assert(OrcCompressionCodec.LZO.name() === reader.getCompressionKind.name)
      }
    }
  }

  test("Schema discovery on empty ORC files") {
    // SPARK-8501 is fixed.
    withTempPath { dir =>
      val path = dir.getCanonicalPath

      withTable("empty_orc") {
        withTempView("empty", "single") {
          spark.sql(
            s"""CREATE TABLE empty_orc(key INT, value STRING)
               |USING ORC
               |LOCATION '${dir.toURI}'
             """.stripMargin)

          val emptyDF = Seq.empty[(Int, String)].toDF("key", "value").coalesce(1)
          emptyDF.createOrReplaceTempView("empty")

          // This creates 1 empty ORC file with ORC SerDe.  We are using this trick because
          // Spark SQL ORC data source always avoids write empty ORC files.
          spark.sql(
            s"""INSERT INTO TABLE empty_orc
               |SELECT key, value FROM empty
             """.stripMargin)

          val df = spark.read.orc(path)
          assert(df.schema === emptyDF.schema.asNullable)
          checkAnswer(df, emptyDF)
        }
      }
    }
  }

  test("SPARK-21791 ORC should support column names with dot") {
    withTempDir { dir =>
      val path = new File(dir, "orc").getCanonicalPath
      Seq(Some(1), None).toDF("col.dots").write.orc(path)
      assert(spark.read.orc(path).collect().length == 2)
    }
  }

  test("SPARK-25579 ORC PPD should support column names with dot") {
    withSQLConf(SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> "true") {
      checkPredicatePushDown(spark.range(10).toDF("col.dot"), 10, "`col.dot` == 2")
    }
  }

  test("SPARK-20728 Make ORCFileFormat configurable between sql/hive and sql/core") {
    withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "hive") {
      val e = intercept[AnalysisException] {
        sql("CREATE TABLE spark_20728(a INT) USING ORC")
      }
      assert(e.message.contains("Hive built-in ORC data source must be used with Hive support"))
    }

    withSQLConf(SQLConf.ORC_IMPLEMENTATION.key -> "native") {
      withTable("spark_20728") {
        sql("CREATE TABLE spark_20728(a INT) USING ORC")
        val fileFormat = sql("SELECT * FROM spark_20728").queryExecution.analyzed.collectFirst {
          case l: LogicalRelation => l.relation.asInstanceOf[HadoopFsRelation].fileFormat.getClass
        }
        assert(fileFormat == Some(classOf[OrcFileFormat]))
      }
    }
  }

  test("SPARK-34862: Support ORC vectorized reader for nested column") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val df = spark.range(10).map { x =>
        val stringColumn = s"$x".repeat(10)
        val structColumn = (x, s"$x".repeat(100))
        val arrayColumn = (0 until 5).map(i => (x + i, s"$x".repeat(5)))
        val mapColumn = Map(
          s"$x" -> (x * 0.1, (x, s"$x".repeat(100))),
          (s"$x".repeat(2)) -> (x * 0.2, (x, s"$x".repeat(200))),
          (s"$x".repeat(3)) -> (x * 0.3, (x, s"$x".repeat(300))))
        (x, stringColumn, structColumn, arrayColumn, mapColumn)
      }.toDF("int_col", "string_col", "struct_col", "array_col", "map_col")
      df.write.format("orc").save(path)

      withSQLConf(SQLConf.ORC_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true") {
        val readDf = spark.read.orc(path)
        val vectorizationEnabled = readDf.queryExecution.executedPlan.exists {
          case scan @ (_: FileSourceScanExec | _: BatchScanExec) => scan.supportsColumnar
          case _ => false
        }
        assert(vectorizationEnabled)
        checkAnswer(readDf, df)
      }
    }
  }

  test("SPARK-37728: Reading nested columns with ORC vectorized reader should not " +
    "cause ArrayIndexOutOfBoundsException") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val df = spark.range(100).map { _ =>
        val arrayColumn = (0 until 50).map(_ => (0 until 1000).map(k => k.toString))
        arrayColumn
      }.toDF("record").repartition(1)
      df.write.format("orc").save(path)

      withSQLConf(SQLConf.ORC_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true") {
        val readDf = spark.read.orc(path)
        val vectorizationEnabled = readDf.queryExecution.executedPlan.exists {
          case scan @ (_: FileSourceScanExec | _: BatchScanExec) => scan.supportsColumnar
          case _ => false
        }
        assert(vectorizationEnabled)
        checkAnswer(readDf, df)
      }
    }
  }

  test("SPARK-36594: ORC vectorized reader should properly check maximal number of fields") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val df = spark.range(10).map { x =>
        val stringColumn = s"$x".repeat(10)
        val structColumn = (x, s"$x".repeat(100))
        val arrayColumn = (0 until 5).map(i => (x + i, s"$x".repeat(5)))
        val mapColumn = Map(s"$x" -> (x * 0.1, (x, s"$x".repeat(100))))
        (x, stringColumn, structColumn, arrayColumn, mapColumn)
      }.toDF("int_col", "string_col", "struct_col", "array_col", "map_col")
      df.write.format("orc").save(path)

      Seq(("5", false), ("10", true)).foreach {
        case (maxNumFields, vectorizedEnabled) =>
          withSQLConf(SQLConf.ORC_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
            SQLConf.WHOLESTAGE_MAX_NUM_FIELDS.key -> maxNumFields) {
            val scanPlan = spark.read.orc(path).queryExecution.executedPlan
            assert(scanPlan.exists {
              case scan @ (_: FileSourceScanExec | _: BatchScanExec) => scan.supportsColumnar
              case _ => false
            } == vectorizedEnabled)
          }
      }
    }
  }

  test("Read/write all timestamp types") {
    val data = (0 to 255).map { i =>
      (new Timestamp(i), LocalDateTime.of(2019, 3, 21, 0, 2, 3, 456000000 + i))
    } :+ (null, null)

    withOrcFile(data) { file =>
      withAllNativeOrcReaders {
        checkAnswer(spark.read.orc(file), data.toDF().collect())
      }
    }
  }

  test("SPARK-37463: read/write Timestamp ntz to Orc with different time zone") {
    DateTimeTestUtils.withDefaultTimeZone(DateTimeTestUtils.LA) {
      val sqlText = """
                      |select
                      | timestamp_ntz '2021-06-01 00:00:00' ts_ntz1,
                      | timestamp_ntz '1883-11-16 00:00:00.0' as ts_ntz2,
                      | timestamp_ntz '2021-03-14 02:15:00.0' as ts_ntz3
                      |""".stripMargin

      withTempPath { dir =>
        val path = dir.getCanonicalPath
        val df = sql(sqlText)

        df.write.mode("overwrite").orc(path)

        val query = s"select * from `orc`.`$path`"

        DateTimeTestUtils.outstandingZoneIds.foreach { zoneId =>
          DateTimeTestUtils.withDefaultTimeZone(zoneId) {
            withAllNativeOrcReaders {
              checkAnswer(sql(query), df)
            }
          }
        }
      }
    }
  }

  test("SPARK-57455: ORC reads nanos timestamps with vectorized and non-vectorized readers") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      val wallClocks = Seq(
        LocalDateTime.of(1970, 1, 1, 0, 0, 0, 0),
        LocalDateTime.of(1970, 1, 1, 0, 0, 1, 900),
        LocalDateTime.of(1970, 1, 1, 0, 20, 34, 567890123))
      foreachNanosPrecision { precision =>
        Seq(TimestampNTZNanosType(precision), TimestampLTZNanosType(precision)).foreach {
          nanosType =>
            val inputDf = nanosTimestampDf(nanosType, wallClocks)
            val expected = inputDf.collect()
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              inputDf.write.mode("overwrite").orc(path)
              Seq(true, false).foreach { vectorized =>
                withSQLConf(SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
                  checkAnswer(
                    spark.read.schema(new StructType().add("ts", nanosType)).orc(path),
                    expected)
                }
              }
            }
        }
      }
    }
  }

  test("SPARK-59740: ORC round-trips a NULL nanosecond timestamp") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      foreachNanosPrecision { precision =>
        Seq(TimestampNTZNanosType(precision), TimestampLTZNanosType(precision)).foreach {
          nanosType =>
            val schema = new StructType().add("ts", nanosType)
            val inputDf = spark.createDataFrame(
              spark.sparkContext.parallelize(Seq(Row(null))), schema)
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              inputDf.write.mode("overwrite").orc(path)
              Seq(true, false).foreach { vectorized =>
                withSQLConf(SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
                  checkAnswer(spark.read.schema(schema).orc(path), Row(null))
                }
              }
            }
        }
      }
    }
  }

  test("SPARK-57455: nanos timestamps survive a time-zone change across ORC write/read") {
    // The NTZ wall clock stays zone-independent and the LTZ instant is preserved even when the
    // writer's and reader's JVM default time zones differ: NTZ goes through an ORC TIMESTAMP
    // (which preserves the local wall-clock fields) via the default-zone valueOf/toLocalDateTime
    // on both ends, and LTZ goes through an ORC TIMESTAMP_INSTANT (instant-preserving) via
    // epoch-based conversions, so neither depends on the default zone matching across the round
    // trip.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      val wallClock = Seq(LocalDateTime.of(1970, 1, 1, 0, 20, 34, 567890123))
      foreachNanosPrecision { precision =>
        Seq(TimestampNTZNanosType(precision), TimestampLTZNanosType(precision)).foreach {
          nanosType =>
            val inputDf = nanosTimestampDf(nanosType, wallClock)
            val expected = inputDf.collect()
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              DateTimeTestUtils.withDefaultTimeZone(DateTimeTestUtils.LA) {
                inputDf.write.mode("overwrite").orc(path)
              }
              Seq(true, false).foreach { vectorized =>
                withSQLConf(SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
                  DateTimeTestUtils.withDefaultTimeZone(DateTimeTestUtils.UTC) {
                    checkAnswer(
                      spark.read.schema(new StructType().add("ts", nanosType)).orc(path),
                      expected)
                  }
                }
              }
            }
        }
      }
    }
  }

  test("SPARK-57455: nanos timestamp type is inferred from ORC without an explicit schema") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      val wallClock = Seq(LocalDateTime.of(1970, 1, 1, 0, 20, 34, 567890123))
      foreachNanosPrecision { precision =>
        Seq(TimestampNTZNanosType(precision), TimestampLTZNanosType(precision)).foreach {
          nanosType =>
            val inputDf = nanosTimestampDf(nanosType, wallClock)
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              inputDf.write.mode("overwrite").orc(path)
              // Read without supplying a schema: the nanos type is recovered from the
              // spark.sql.catalyst.type attribute stored in the ORC type description.
              val readBack = spark.read.orc(path)
              assert(readBack.schema("ts").dataType === nanosType)
              checkAnswer(readBack, inputDf)
            }
        }
      }
    }
  }

  test("SPARK-57455: ORC round-trips the min/max values of nanos timestamp types") {
    // The documented range is [0001-01-01T00:00:00.000000000, 9999-12-31T23:59:59.999999999]
    // (at UTC for LTZ); check both ends round-trip through ORC with both readers, at every
    // supported precision (the max's sub-micro digits are truncated to the precision).
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      val bounds = Seq(
        LocalDateTime.of(1, 1, 1, 0, 0, 0, 0),
        LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999999))
      foreachNanosPrecision { precision =>
        Seq(TimestampNTZNanosType(precision), TimestampLTZNanosType(precision)).foreach {
          nanosType =>
            val inputDf = nanosTimestampDf(nanosType, bounds)
            val expected = inputDf.collect()
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              inputDf.write.mode("overwrite").orc(path)
              Seq(true, false).foreach { vectorized =>
                withSQLConf(SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
                  checkAnswer(
                    spark.read.schema(new StructType().add("ts", nanosType)).orc(path),
                    expected)
                }
              }
            }
        }
      }
    }
  }

  test("SPARK-57823: ORC predicate pushdown returns correct results for nanos timestamps") {
    // One wall clock per second across a minute so each row lands in a distinct stripe below, all
    // carrying sub-microsecond digits so the nanosecond fraction participates in the comparison.
    val numRows = 60
    val wallClocks = (0 until numRows).map { s =>
      LocalDateTime.of(2020, 5, 25, 10, 0, s, 123456789)
    }
    def checkNanosPushdown(): Unit = {
      foreachNanosPrecision { precision =>
        Seq(TimestampNTZNanosType(precision), TimestampLTZNanosType(precision)).foreach {
          nanosType =>
            val inputDf = nanosTimestampDf(nanosType, wallClocks)
            // A boundary literal (row 30) expressed as the nanos external type, so a `< threshold`
            // predicate keeps exactly the first 30 rows.
            val boundary = nanosType match {
              case _: TimestampNTZNanosType => Literal.create(wallClocks(30), nanosType)
              case _: TimestampLTZNanosType =>
                Literal.create(wallClocks(30).toInstant(ZoneOffset.UTC), nanosType)
            }
            // Rebuilt against each DataFrame's own `ts` attribute so the filter resolves cleanly.
            def keepFirstHalf(df: DataFrame): Column = df("ts") < Column(boundary)
            withTempPath { dir =>
              val path = dir.getCanonicalPath
              // Repartition so the rows are spread over several ORC files/stripes, giving the
              // pushed-down search argument something to skip.
              inputDf.repartition(numRows).write.orc(path)
              Seq(true, false).foreach { vectorized =>
                withSQLConf(
                    SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized.toString,
                    SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> "true") {
                  val read = spark.read.schema(new StructType().add("ts", nanosType)).orc(path)

                  // Results are correct: the pushdown must not drop or corrupt matching rows.
                  checkAnswer(
                    read.where(keepFirstHalf(read)), inputDf.where(keepFirstHalf(inputDf)))

                  // Pushdown actually skips data: with the Spark-side filter removed, fewer than
                  // all rows survive, proving the ORC search argument pruned stripes.
                  assert(stripSparkFilter(read.where(keepFirstHalf(read))).count() < numRows)
                }
              }
            }
        }
      }
    }

    // The LTZ column stores the UTC instant; the JVM default zone enters only at comparison time,
    // when ORC evaluates the pushed predicate against the non-UTC timestamp statistics. So a
    // literal built in the wrong frame would only diverge from the stripe stats outside UTC. Run
    // under zones with both offset signs so timezone handling is exercised, not just UTC where such
    // a bug is masked.
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      Seq(DateTimeTestUtils.UTC, DateTimeTestUtils.LA, DateTimeTestUtils.JST).foreach { zoneId =>
        DateTimeTestUtils.withDefaultTimeZone(zoneId)(checkNanosPushdown())
      }
    }
  }

  test("SPARK-57823: LTZ nanos pushdown stays correct across a DST spring-forward gap") {
    // Timestamp.valueOf maps a wall clock inside the JVM zone's spring-forward gap one hour ahead,
    // so for instants whose UTC wall clock lands in that gap the literal frame is non-monotonic.
    // Under America/Los_Angeles the gap is 2020-03-08 02:00..03:00, so lay data one minute apart
    // straddling it (UTC wall clocks 01:30..03:29) with a boundary at 02:45. checkAnswer must hold:
    // in the gap the pushed predicate may only turn conservative (skip fewer stripes), never prune
    // a stripe that holds matching rows.
    val numRows = 120
    val base = LocalDateTime.of(2020, 3, 8, 1, 30, 0, 123456789)
    val wallClocks = (0 until numRows).map(m => base.plusMinutes(m))
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      DateTimeTestUtils.withDefaultTimeZone(DateTimeTestUtils.LA) {
        foreachNanosPrecision { precision =>
          val nanosType = TimestampLTZNanosType(precision)
          val inputDf = nanosTimestampDf(nanosType, wallClocks)
          val boundary = Literal.create(
            LocalDateTime.of(2020, 3, 8, 2, 45, 0, 0).toInstant(ZoneOffset.UTC), nanosType)
          def keepBeforeGapBoundary(df: DataFrame): Column = df("ts") < Column(boundary)
          withTempPath { dir =>
            val path = dir.getCanonicalPath
            inputDf.repartition(numRows).write.orc(path)
            Seq(true, false).foreach { vectorized =>
              withSQLConf(
                  SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized.toString,
                  SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> "true") {
                val read = spark.read.schema(new StructType().add("ts", nanosType)).orc(path)
                checkAnswer(
                  read.where(keepBeforeGapBoundary(read)),
                  inputDf.where(keepBeforeGapBoundary(inputDf)))
              }
            }
          }
        }
      }
    }
  }

  test("SPARK-60436: ORC predicate pushdown on timestamps with sub-millisecond digits") {
    // Each value is written to its own file, so a pushed down predicate that skips a file with a
    // matching row changes the result. `00:00:00.123` is `value` truncated to milliseconds.
    val types = TimestampType +:
      (TimestampNTZNanosType.MIN_PRECISION to TimestampNTZNanosType.MAX_PRECISION).flatMap { p =>
        Seq(TimestampNTZNanosType(p), TimestampLTZNanosType(p))
      }
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      types.foreach { dataType =>
        def ts(time: String): String = s"CAST('2020-01-01 $time' AS ${dataType.sql})"
        val value = ts("00:00:00.123456789")
        val input = sql(s"SELECT ${ts("00:00:00.123")} AS ts UNION ALL SELECT $value " +
          s"UNION ALL SELECT ${ts("00:00:01")}")
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          input.coalesce(1).write.option("maxRecordsPerFile", 1).orc(path)
          Seq(true, false).foreach { vectorized =>
            withSQLConf(SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
              val df = spark.read.schema(input.schema).orc(path)
              Seq(
                s"ts = $value",
                s"ts <=> $value",
                s"ts IN ($value, ${ts("00:00:01")})",
                s"ts < $value",
                s"ts <= $value",
                s"ts > $value",
                s"ts >= $value",
                s"ts != $value",
                s"ts NOT IN ($value, ${ts("00:00:01")})"
              ).foreach { condition =>
                checkAnswer(df.where(condition), input.where(condition))
              }
              // The pushed down value keeps its sub-millisecond digits and skips the other files.
              checkAnswer(
                stripSparkFilter(df.where(s"ts = $value")), input.where(s"ts = $value"))
            }
          }
        }
      }
    }
  }

  test("SPARK-57455: ORC round-trips nanos timestamps in nested/complex types") {
    withSQLConf(SQLConf.TIMESTAMP_NANOS_TYPES_ENABLED.key -> "true") {
      val wallClocks = Seq(LocalDateTime.of(1970, 1, 1, 0, 20, 34, 567890123))
      foreachNanosPrecision { precision =>
        Seq(TimestampNTZNanosType(precision), TimestampLTZNanosType(precision)).foreach {
          nanosType =>
            withTempView("nanos_input") {
              nanosTimestampDf(nanosType, wallClocks).createOrReplaceTempView("nanos_input")
              val nested = sql(
                """SELECT
                  |  named_struct('ts', ts) AS struct_ts,
                  |  array(ts) AS array_ts,
                  |  map('k', ts) AS map_ts
                  |FROM nanos_input
                  |""".stripMargin)
              withTempPath { dir =>
                val path = dir.getCanonicalPath
                nested.write.mode("overwrite").orc(path)
                Seq(true, false).foreach { vectorized =>
                  withSQLConf(SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
                    val readBack = spark.read.schema(nested.schema).orc(path)
                    checkAnswer(readBack, nested)
                  }
                }
              }
            }
        }
      }
    }
  }

  // SPARK-39519: Ignore this case because it requires more than 4g heap memory to ensure test
  // stability when use Java 11. Should test it manually when upgrading `hive-storage-api`
  ignore("SPARK-39387: BytesColumnVector should not throw RuntimeException due to overflow") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val df = spark.range(1, 22, 1, 1).map { _ =>
        val byteData = createArray[Byte](1024 * 1024, 'X')
        val mapData = (1 to 100).map(i => (i, byteData))
        mapData
      }.toDF()
      df.write.format("orc").save(path)
    }
  }

  test("SPARK-39381: Make vectorized orc columar writer batch size configurable") {
    Seq(10, 100).foreach(batchSize => {
      withSQLConf(SQLConf.ORC_VECTORIZED_WRITER_BATCH_SIZE.key -> batchSize.toString) {
        withTempPath { dir =>
          val path = dir.getCanonicalPath
          val df = spark.range(1, 1024, 1, 1).map { _ =>
            val byteData = createArray[Byte](5 * 1024 * 1024, 'X')
            byteData
          }.toDF()
          df.write.format("orc").save(path)
        }
      }
    })
  }

  test("SPARK-39830: Reading ORC table that requires type promotion may throw AIOOBE") {
    withSQLConf(SQLConf.ORC_VECTORIZED_WRITER_BATCH_SIZE.key -> "1",
      "orc.stripe.size" -> "10240",
      "orc.rows.between.memory.checks" -> "1") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        val df = spark.range(1, 1 + 512, 1, 1).map { i =>
          if (i == 1) {
            (i, createArray[Byte](5 * 1024 * 1024, 'X'))
          } else {
            (i, createArray[Byte](1, 'X'))
          }
        }.toDF("c1", "c2")
        df.write.format("orc").save(path)
        withTable("t1") {
          spark.sql(s"create table t1 (c1 string,c2 binary) using orc location '$path'")
          spark.sql("select * from t1").collect()
        }
      }
    }
  }

  test("TIME type support for ORC format") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val df = spark.sql("""
        SELECT
          id,
          TIME'09:30:00' as morning,
          TIME'14:45:30.123456' as afternoon,
          TIME'23:59:59.999999' as end_of_day,
          TIME'00:00:00' as midnight,
          CASE WHEN id % 2 = 0 THEN TIME'12:30:00' ELSE NULL END as nullable_time
        FROM VALUES (1), (2), (3) AS t(id)
      """)

      df.write.mode("overwrite").orc(path)
      val result = spark.read.orc(path)

      Seq("morning", "afternoon", "end_of_day", "midnight", "nullable_time").foreach { col =>
        assert(result.schema(col).dataType == TimeType(6))
      }
      checkAnswer(result, df)
    }
  }

  test("TIME type with different precisions in ORC") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val df = spark.sql("""
        SELECT
          CAST(TIME'12:34:56' AS TIME(0)) as time_p0,
          CAST(TIME'12:34:56.1' AS TIME(1)) as time_p1,
          CAST(TIME'12:34:56.12' AS TIME(2)) as time_p2,
          CAST(TIME'12:34:56.123' AS TIME(3)) as time_p3,
          CAST(TIME'12:34:56.1234' AS TIME(4)) as time_p4,
          CAST(TIME'12:34:56.12345' AS TIME(5)) as time_p5,
          CAST(TIME'12:34:56.123456' AS TIME(6)) as time_p6,
          CAST(TIME'12:34:56.1234567' AS TIME(7)) as time_p7,
          CAST(TIME'12:34:56.12345678' AS TIME(8)) as time_p8,
          CAST(TIME'12:34:56.123456789' AS TIME(9)) as time_p9
      """)

      df.write.mode("overwrite").orc(path)
      val result = spark.read.orc(path)

      (0 to TimeType.MAX_PRECISION).foreach { p =>
        assert(result.schema(s"time_p$p").dataType == TimeType(p))
      }
      checkAnswer(result, df)
    }
  }

  test("SPARK-60362: IS NULL on a nested field keeps rows whose parent struct is NULL") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      val input = sql(
        """SELECT CASE
          |  WHEN id = 0 THEN NULL
          |  WHEN id = 1 THEN named_struct('m', CAST(NULL AS STRUCT<c: BIGINT>))
          |  WHEN id = 2 THEN named_struct('m', named_struct('c', CAST(NULL AS BIGINT)))
          |  ELSE named_struct('m', named_struct('c', id))
          |END AS a, id AS x FROM range(4)""".stripMargin)
      input.coalesce(1).write.orc(path)
      val expected = Seq(
        "a.m.c IS NULL" -> Seq(Row(null, 0L), Row(Row(null), 1L), Row(Row(Row(null)), 2L)),
        "a.m IS NULL" -> Seq(Row(null, 0L), Row(Row(null), 1L)),
        "a IS NULL" -> Seq(Row(null, 0L)),
        "a.m.c IS NOT NULL" -> Seq(Row(Row(Row(3L)), 3L)),
        "a.m.c <=> NULL" -> Seq(Row(null, 0L), Row(Row(null), 1L), Row(Row(Row(null)), 2L)),
        "NOT (a.m.c IS NOT NULL)" ->
          Seq(Row(null, 0L), Row(Row(null), 1L), Row(Row(Row(null)), 2L)),
        "a.m.c IS NULL OR a.m.c = 99" ->
          Seq(Row(null, 0L), Row(Row(null), 1L), Row(Row(Row(null)), 2L)),
        "a.m.c IS NULL AND x = 0" -> Seq(Row(null, 0L)),
        "a.m.c = 3" -> Seq(Row(Row(Row(3L)), 3L))
      )
      Seq(true, false).foreach { pushdown =>
        Seq(true, false).foreach { vectorized =>
          withSQLConf(
              SQLConf.ORC_FILTER_PUSHDOWN_ENABLED.key -> pushdown.toString,
              SQLConf.ORC_VECTORIZED_READER_ENABLED.key -> vectorized.toString) {
            val df = spark.read.orc(path)
            expected.foreach { case (cond, rows) =>
              checkAnswer(df.where(cond), rows)
            }
          }
        }
      }
    }
  }
}

class OrcV1QuerySuite extends OrcQuerySuite {
  override protected def sparkConf: SparkConf =
    super
      .sparkConf
      .set(SQLConf.USE_V1_SOURCE_LIST, "orc")
}

@DataSourceV2Test
class OrcV2QuerySuite extends OrcQuerySuite {
  override protected def sparkConf: SparkConf =
    super
      .sparkConf
      .set(SQLConf.USE_V1_SOURCE_LIST, "")
}
