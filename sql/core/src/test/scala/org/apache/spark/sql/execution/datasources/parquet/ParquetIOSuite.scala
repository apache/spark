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

package org.apache.spark.sql.execution.datasources.parquet

import java.io.{ByteArrayInputStream, IOException}
import java.math.{BigDecimal => JBigDecimal}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.{LocalDateTime, LocalTime}
import java.util.{Arrays, Locale}
import java.util.concurrent.ConcurrentHashMap

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag
import scala.reflect.runtime.universe.TypeTag

import com.google.common.primitives.UnsignedLong
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Abortable, FileSystem, FSDataOutputStream, LocalFileSystem, Path, StreamCapabilities}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.mapreduce.{JobContext, TaskAttemptContext}
import org.apache.hadoop.util.Progressable
import org.apache.parquet.bytes.BytesUtils
import org.apache.parquet.column.{Encoding, ParquetProperties}
import org.apache.parquet.column.ParquetProperties.WriterVersion.PARQUET_1_0
import org.apache.parquet.example.data.Group
import org.apache.parquet.example.data.simple.{SimpleGroup, SimpleGroupFactory}
import org.apache.parquet.format.{PageType, Util}
import org.apache.parquet.hadoop._
import org.apache.parquet.hadoop.api.WriteSupport
import org.apache.parquet.hadoop.example.ExampleParquetWriter
import org.apache.parquet.hadoop.metadata.CompressionCodecName.SNAPPY
import org.apache.parquet.hadoop.util.{HadoopInputFile, HadoopOutputFile}
import org.apache.parquet.io.{OutputFile, ParquetDecodingException}
import org.apache.parquet.io.api.{Binary, RecordConsumer}
import org.apache.parquet.schema.{MessageType, MessageTypeParser}
import org.apache.parquet.schema.PrimitiveComparator.UNSIGNED_LEXICOGRAPHICAL_BINARY_COMPARATOR
import org.mockito.ArgumentCaptor
import org.mockito.Mockito.{inOrder, mock, times, verify}
import org.scalatest.concurrent.{Signaler, ThreadSignaler}
import org.scalatest.time.{Seconds, Span}

import org.apache.spark.{SPARK_VERSION_SHORT, SparkException, SparkRuntimeException, SparkUpgradeException, TestUtils}
import org.apache.spark.paths.SparkPath
import org.apache.spark.rdd.RDD
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, GenericInternalRow, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, DateTimeConstants, DateTimeUtils, GenericArrayData}
import org.apache.spark.sql.catalyst.util.DateTimeTestUtils.localTime
import org.apache.spark.sql.execution.{SparkPlan, UnaryExecNode}
import org.apache.spark.sql.execution.datasources.{
  FileFormat, PartitionedFile, SQLHadoopMapReduceCommitProtocol}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.tags.SlowSQLTest
import org.apache.spark.unsafe.Platform
import org.apache.spark.unsafe.types.UTF8String

/**
 * A test suite that tests basic Parquet I/O.
 */
@SlowSQLTest
class ParquetIOSuite extends ParquetTest with SharedSparkSession {
  import testImplicits._

  /**
   * Writes `data` to a Parquet file, reads it back and check file contents.
   */
  protected def checkParquetFile[T <: Product : ClassTag: TypeTag](data: Seq[T]): Unit = {
    withParquetDataFrame(data)(r => checkAnswer(r, data.map(Row.fromTuple)))
  }

  test("basic data types (without binary)") {
    val data = (1 to 4).map { i =>
      (i % 2 == 0, i, i.toLong, i.toFloat, i.toDouble)
    }
    checkParquetFile(data)
  }

  test("raw binary") {
    val data = (1 to 4).map(i => Tuple1(Array.fill(3)(i.toByte)))
    withParquetDataFrame(data) { df =>
      assertResult(data.map(_._1.mkString(",")).sorted) {
        df.collect().map(_.getAs[Array[Byte]](0).mkString(",")).sorted
      }
    }
  }

  test("binary writer reuses slices in unsafe rows and arrays") {
    val original = UnsafeProjection.create(binaryCaptureSchema)(binaryCaptureRow)
    val padding = 16
    val backing = Array.fill[Byte](original.getSizeInBytes + 2 * padding)(42)
    original.writeToMemory(backing, Platform.BYTE_ARRAY_OFFSET + padding)
    val row = new UnsafeRow(2)
    row.pointTo(backing, Platform.BYTE_ARRAY_OFFSET + padding, original.getSizeInBytes)

    val binaries = captureBinaryWrites(row)
    binaries.zip(Seq(Array[Byte](0, -1, -128), Array.emptyByteArray)).foreach {
      case (binary, expected) =>
        assert(binary.isBackingBytesReused)
        assert(binary.toByteBuffer.array() eq backing)
        assert(binary.getBytes.sameElements(expected))
    }
  }

  test("binary writer copies off-heap rows and arrays") {
    val original = UnsafeProjection.create(binaryCaptureSchema)(binaryCaptureRow)
    val address = Platform.allocateMemory(original.getSizeInBytes)
    try {
      original.writeToMemory(null, address)
      val row = new UnsafeRow(2)
      row.pointTo(null, address, original.getSizeInBytes)
      val binaries = captureBinaryWrites(row)
      Platform.setMemory(address, 42.toByte, original.getSizeInBytes)
      assertCopiedBinaries(binaries)
    } finally {
      Platform.freeMemory(address)
    }
  }

  test("binary writer copies rows and arrays backed by other primitive arrays") {
    val original = UnsafeProjection.create(binaryCaptureSchema)(binaryCaptureRow)
    val backing = new Array[Long](original.getSizeInBytes / 8)
    val offset = Platform.LONG_ARRAY_OFFSET
    original.writeToMemory(backing, offset)
    val row = new UnsafeRow(2)
    row.pointTo(backing, offset, original.getSizeInBytes)
    val binaries = captureBinaryWrites(row)
    Arrays.fill(backing, 0L)
    assertCopiedBinaries(binaries)
  }

  test("binary writer accepts byte arrays in generic rows and arrays") {
    val row = binaryCaptureRow
    val binaries = captureBinaryWrites(row)
    assert(binaries.head.isBackingBytesReused)
    assert(binaries.head.toByteBuffer.array() eq row.getBinary(0))
    assert(binaries.head.getBytes.sameElements(Array[Byte](0, -1, -128)))
    assert(binaries(1).isBackingBytesReused)
    assert(binaries(1).toByteBuffer.array() eq row.getArray(1).getBinary(0))
    assert(binaries(1).length() == 0)
  }

  for {
    (dictionary, enabled, pageSize, dictionaryPages, plainPages) <- Seq(
      ("off", false, 1024 * 1024, false, true),
      ("on", true, 1024 * 1024, true, false),
      ("fallback", true, 4096, true, true))
    version <- ParquetProperties.WriterVersion.values()
  } {
    test(s"binary writer preserves reused heap rows, dictionary $dictionary, writer $version") {
      val projection = UnsafeProjection.create(reusedBinarySchema)
      val backing = new Array[Byte](64 * 1024)
      val row = new UnsafeRow(reusedBinarySchema.length)
      checkReusedBinaryWrites(version, enabled, pageSize, dictionaryPages, plainPages) {
        (writer, input) =>
          val projected = projection(input)
          Arrays.fill(backing, 42.toByte)
          projected.writeToMemory(backing, Platform.BYTE_ARRAY_OFFSET + 16)
          row.pointTo(backing, Platform.BYTE_ARRAY_OFFSET + 16, projected.getSizeInBytes)
          writer.write(row)
          Arrays.fill(backing, 63.toByte)
      }
    }
  }

  test("SPARK-11694 Parquet logical types are not being tested properly") {
    val parquetSchema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int32 a(INT_8);
        |  required int32 b(INT_16);
        |  required int32 c(DATE);
        |  required int32 d(DECIMAL(1,0));
        |  required int64 e(DECIMAL(10,0));
        |  required binary f(UTF8);
        |  required binary g(ENUM);
        |  required binary h(DECIMAL(32,0));
        |  required fixed_len_byte_array(32) i(DECIMAL(32,0));
        |  required int64 j(TIMESTAMP_MILLIS);
        |  required int64 k(TIMESTAMP_MICROS);
        |  required int64 l(TIME(MICROS, false));
        |}
      """.stripMargin)

    val expectedSparkTypes = Seq(ByteType, ShortType, DateType, DecimalType(1, 0),
      DecimalType(10, 0), StringType, StringType, DecimalType(32, 0), DecimalType(32, 0),
      TimestampType, TimestampType, TimeType(TimeType.MICROS_PRECISION))

    withTempPath { location =>
      val path = new Path(location.getCanonicalPath)
      val conf = spark.sessionState.newHadoopConf()
      writeMetadata(parquetSchema, path, conf)
      readParquetFile(path.toString)(df => {
        val sparkTypes = df.schema.map(_.dataType)
        assert(sparkTypes === expectedSparkTypes)
      })
    }
  }

  test("SPARK-41096: FIXED_LEN_BYTE_ARRAY support") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path): Unit = {
        val schemaStr =
          """message root {
            |  required FIXED_LEN_BYTE_ARRAY(1) a;
            |  required FIXED_LEN_BYTE_ARRAY(3) b;
            |}
        """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)

        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        (0 until 10).map(_.toString).foreach { n =>
          val record = new SimpleGroup(schema)
          record.add(0, Binary.fromString(n))
          record.add(1, Binary.fromString(n + n + n))
          writer.write(record)
        }
        writer.close()
      }

      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path)
        Seq(true, false).foreach { vectorizedReaderEnabled =>
          readParquetFile(path.toString, vectorizedReaderEnabled) { df =>
            checkAnswer(df, (48 until 58).map(n => // char '0' is 48 in ascii
              Row(Array(n), Array(n, n, n))))
          }
        }
      }
    }
  }

  test("string") {
    val data = (1 to 4).map(i => Tuple1(i.toString))
    // Property spark.sql.parquet.binaryAsString shouldn't affect Parquet files written by Spark SQL
    // as we store Spark SQL schema in the extra metadata.
    withSQLConf(SQLConf.PARQUET_BINARY_AS_STRING.key -> "false")(checkParquetFile(data))
    withSQLConf(SQLConf.PARQUET_BINARY_AS_STRING.key -> "true")(checkParquetFile(data))
  }

  /**
   * Values covering what a Parquet string writer has to get right: nulls, empty and repeated
   * values that feed the dictionary, multi-byte and surrogate-pair UTF-8, values long enough to
   * force dictionary fallback, and embedded NULs. Independent of the writer settings and of how
   * a test stores each value, so it is built once for the whole suite.
   */
  private lazy val reusedStringTestValues: Seq[String] = {
    // scalastyle:off nonascii
    val long = "very-long-\u96ea" * 1024
    (0 until 1024).map { id =>
      id % 8 match {
        case 0 => null
        case 1 => ""
        case 2 => "repeated"
        case 3 => "\u96ea\u2603\u00e9\ud801\udc00"
        case 4 if id >= 256 => s"id-$id-" + "x" * 128
        case 5 if id >= 256 => long
        case 6 => "\u0000inside\u0000"
        case _ => "escape-\"\\\n\t"
      }
    }
    // scalastyle:on nonascii
  }

  private def parquetWriterConf(schema: StructType): Configuration = {
    val conf = spark.sessionState.newHadoopConf()
    ParquetWriteSupport.setSchema(schema, conf)
    conf.set(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key, "false")
    conf.set(SQLConf.PARQUET_OUTPUT_TIMESTAMP_TYPE.key, "TIMESTAMP_MICROS")
    conf.set(SQLConf.PARQUET_FIELD_ID_WRITE_ENABLED.key, "false")
    conf.set(SQLConf.PARQUET_ANNOTATE_VARIANT_LOGICAL_TYPE.key, "false")
    conf
  }

  private class InternalRowParquetWriterBuilder(file: OutputFile)
    extends ParquetWriter.Builder[InternalRow, InternalRowParquetWriterBuilder](file) {

    override protected def self(): InternalRowParquetWriterBuilder = this

    override protected def getWriteSupport(conf: Configuration): WriteSupport[InternalRow] =
      new ParquetWriteSupport
  }

  test("OBJECT nested nullable rows use STRUCT Parquet group layout") {
    val innerObject = SqlObjectType(Array(StructField("leaf", IntegerType)))
    val outerObject = SqlObjectType(Array(StructField("nested", innerObject)))
    val objectSchema = StructType(Seq(StructField("outer", outerObject)))
    val innerStruct = StructType(Seq(StructField("leaf", IntegerType)))
    val outerStruct = StructType(Seq(StructField("nested", innerStruct)))
    val structSchema = StructType(Seq(StructField("outer", outerStruct)))
    val rows = Seq(
      InternalRow(null),
      InternalRow(InternalRow(null)),
      InternalRow(InternalRow(InternalRow(null))),
      InternalRow(InternalRow(InternalRow(7))))

    def verifyWrites(schema: StructType, objectTypeEnabled: Boolean): Unit = {
      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> objectTypeEnabled.toString) {
        val support = new ParquetWriteSupport
        support.init(parquetWriterConf(schema))
        rows.zipWithIndex.foreach { case (row, index) =>
          // Mock RecordConsumer to record the calls the write support makes, so the test can
          // check their group and field nesting in order without writing a Parquet file.
          val consumer = mock(classOf[RecordConsumer])
          support.prepareForWrite(consumer)
          support.write(row)

          val ordered = inOrder(consumer)
          ordered.verify(consumer).startMessage()
          if (index >= 1) {
            ordered.verify(consumer).startField("outer", 0)
            ordered.verify(consumer).startGroup()
          }
          if (index >= 2) {
            ordered.verify(consumer).startField("nested", 0)
            ordered.verify(consumer).startGroup()
          }
          if (index >= 3) {
            ordered.verify(consumer).startField("leaf", 0)
            ordered.verify(consumer).addInteger(7)
            ordered.verify(consumer).endField("leaf", 0)
          }
          if (index >= 2) {
            ordered.verify(consumer).endGroup()
            ordered.verify(consumer).endField("nested", 0)
          }
          if (index >= 1) {
            ordered.verify(consumer).endGroup()
            ordered.verify(consumer).endField("outer", 0)
          }
          ordered.verify(consumer).endMessage()
          ordered.verifyNoMoreInteractions()
        }
      }
    }

    verifyWrites(objectSchema, objectTypeEnabled = true)
    verifyWrites(structSchema, objectTypeEnabled = false)

    val parquetSchema =
      """message root {
        |  optional group outer {
        |    optional group nested {
        |      optional int32 leaf;
        |    }
        |  }
        |}
        |""".stripMargin
    val expected = Seq(
      Row(null),
      Row(Row(null)),
      Row(Row(Row(null))),
      Row(Row(Row(7))))

    import ParquetCompatibilityTest._
    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "nested-object.parquet").toString
      writeDirect(path, parquetSchema,
        { rc => rc.message {} },
        { rc => rc.message {
          rc.field("outer", 0) {
            rc.group {}
          }
        } },
        { rc => rc.message {
          rc.field("outer", 0) {
            rc.group {
              rc.field("nested", 0) {
                rc.group {}
              }
            }
          }
        } },
        { rc => rc.message {
          rc.field("outer", 0) {
            rc.group {
              rc.field("nested", 0) {
                rc.group {
                  rc.field("leaf", 0) {
                    rc.addInteger(7)
                  }
                }
              }
            }
          }
        } })

      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "true") {
        withAllParquetReaders {
          val conf = spark.sessionState.newHadoopConf()
          val reader = new ParquetFileFormat().buildReaderWithPartitionValues(
            spark,
            structSchema,
            new StructType(),
            objectSchema,
            Nil,
            Map(FileFormat.OPTION_RETURNING_BATCH -> "false"),
            conf)
          val filePath = new Path(path)
          val file = PartitionedFile(
            InternalRow.empty,
            SparkPath.fromPathString(path),
            0,
            filePath.getFileSystem(conf).getFileStatus(filePath).getLen)
          val rows = reader(file).map(_.copy()).toSeq
          val actual = rows.map { row =>
            Row(if (row.isNullAt(0)) null else {
              val outer = row.getStruct(0, 1)
              Row(if (outer.isNullAt(0)) null else {
                val nested = outer.getStruct(0, 1)
                Row(if (nested.isNullAt(0)) null else nested.getInt(0))
              })
            })
          }
          assert(actual === expected)
        }
        val inferred = spark.read.parquet(path).schema
        assert(inferred === structSchema)
        val inferredOuter = inferred("outer").dataType.asInstanceOf[StructType]
        assert(inferredOuter("nested").dataType.isInstanceOf[StructType])
      }

      withSQLConf(SQLConf.OBJECT_TYPE_ENABLED.key -> "false") {
        withAllParquetReaders {
          val result = spark.read.schema(structSchema).parquet(path)
          assert(result.schema === structSchema)
          checkAnswer(result, expected)
        }
      }
    }
  }

  test("row-based Parquet reader handles legacy 2-level LIST of OBJECT elements") {
    import ParquetCompatibilityTest._
    val flatLegacySchema =
      """message root {
        |  optional group l (LIST) {
        |    repeated group element {
        |      required binary str (UTF8);
        |      required int32 num;
        |    }
        |  }
        |}
        |""".stripMargin
    val nestedLegacySchema =
      """message root {
        |  optional group l (LIST) {
        |    repeated group element {
        |      optional group inner {
        |        required binary str (UTF8);
        |      }
        |      required int32 num;
        |    }
        |  }
        |}
        |""".stripMargin

    def readListRows(path: String, requestedSchema: StructType): Seq[InternalRow] = {
      val conf = spark.sessionState.newHadoopConf()
      val filePath = new Path(path)
      val file = PartitionedFile(
        InternalRow.empty,
        SparkPath.fromPathString(path),
        0,
        filePath.getFileSystem(conf).getFileStatus(filePath).getLen)
      val reader = new ParquetFileFormat().buildReaderWithPartitionValues(
        spark,
        requestedSchema,
        new StructType(),
        requestedSchema,
        Nil,
        Map(FileFormat.OPTION_RETURNING_BATCH -> "false"),
        conf)
      reader(file).map(_.copy()).toSeq
    }

    withTempDir { dir =>
      val flatPath = new Path(dir.toURI.toString, "legacy-list-flat.parquet").toString
      writeDirect(flatPath, flatLegacySchema, { rc =>
        rc.message {
          rc.field("l", 0) {
            rc.group {
              rc.field("element", 0) {
                rc.group {
                  rc.field("str", 0) { rc.addBinary(Binary.fromString("a")) }
                  rc.field("num", 1) { rc.addInteger(1) }
                }
                rc.group {
                  rc.field("str", 0) { rc.addBinary(Binary.fromString("b")) }
                  rc.field("num", 1) { rc.addInteger(2) }
                }
              }
            }
          }
        }
      })

      val nestedPath = new Path(dir.toURI.toString, "legacy-list-nested.parquet").toString
      writeDirect(nestedPath, nestedLegacySchema, { rc =>
        rc.message {
          rc.field("l", 0) {
            rc.group {
              rc.field("element", 0) {
                rc.group {
                  rc.field("inner", 0) {
                    rc.group {
                      rc.field("str", 0) { rc.addBinary(Binary.fromString("x")) }
                    }
                  }
                  rc.field("num", 1) { rc.addInteger(1) }
                }
              }
            }
          }
        }
      })

      withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
        val flatStructReq = StructType(Seq(
          StructField("l", ArrayType(StructType(Seq(StructField("str", StringType)))))))
        val flatObjectReq = StructType(Seq(
          StructField("l", ArrayType(SqlObjectType(Array(StructField("str", StringType)))))))
        def extractFlat(rows: Seq[InternalRow]): Seq[Seq[String]] = rows.map { r =>
          val arr = r.getArray(0)
          (0 until arr.numElements()).map(i => arr.getStruct(i, 1).getString(0))
        }
        assert(extractFlat(readListRows(flatPath, flatObjectReq)) ===
          extractFlat(readListRows(flatPath, flatStructReq)))
        assert(extractFlat(readListRows(flatPath, flatObjectReq)) === Seq(Seq("a", "b")))

        val innerStruct = StructType(Seq(StructField("str", StringType)))
        val innerObject = SqlObjectType(Array(StructField("str", StringType)))
        val nestedStructReq = StructType(Seq(
          StructField("l", ArrayType(StructType(Seq(StructField("inner", innerStruct)))))))
        val nestedObjectOuterReq = StructType(Seq(
          StructField("l", ArrayType(SqlObjectType(Array(StructField("inner", innerStruct)))))))
        val nestedObjectInnerReq = StructType(Seq(
          StructField("l", ArrayType(StructType(Seq(StructField("inner", innerObject)))))))
        val nestedObjectBothReq = StructType(Seq(
          StructField("l", ArrayType(SqlObjectType(Array(StructField("inner", innerObject)))))))
        def extractNested(rows: Seq[InternalRow]): Seq[Seq[String]] = rows.map { r =>
          val arr = r.getArray(0)
          (0 until arr.numElements()).map(i => arr.getStruct(i, 1).getStruct(0, 1).getString(0))
        }
        val expectedNested = extractNested(readListRows(nestedPath, nestedStructReq))
        assert(expectedNested === Seq(Seq("x")))
        assert(extractNested(readListRows(nestedPath, nestedObjectOuterReq)) === expectedNested)
        assert(extractNested(readListRows(nestedPath, nestedObjectInnerReq)) === expectedNested)
        assert(extractNested(readListRows(nestedPath, nestedObjectBothReq)) === expectedNested)

        // OBJECT nested under ARRAY and MAP fields of an OBJECT element in a legacy 2-level list.
        val arrayInObjSchema =
          """message root {
            |  optional group l (LIST) {
            |    repeated group element {
            |      optional group inner (LIST) {
            |        repeated group list {
            |          optional group element {
            |            required binary str (UTF8);
            |          }
            |        }
            |      }
            |      required int32 num;
            |    }
            |  }
            |}
            |""".stripMargin
        val arrayInObjPath = new Path(dir.toURI.toString, "legacy-list-array-obj.parquet").toString
        writeDirect(arrayInObjPath, arrayInObjSchema, { rc =>
          rc.message {
            rc.field("l", 0) {
              rc.group {
                rc.field("element", 0) {
                  rc.group {
                    rc.field("inner", 0) {
                      rc.group {
                        rc.field("list", 0) {
                          rc.group {
                            rc.field("element", 0) {
                              rc.group {
                                rc.field("str", 0) { rc.addBinary(Binary.fromString("x")) }
                              }
                            }
                          }
                        }
                      }
                    }
                    rc.field("num", 1) { rc.addInteger(1) }
                  }
                }
              }
            }
          }
        })
        val arrayInObjReq = StructType(Seq(StructField(
          "l", ArrayType(SqlObjectType(Array(StructField("inner", ArrayType(innerObject))))))))
        val arrayInObjRows = readListRows(arrayInObjPath, arrayInObjReq)
        assert(arrayInObjRows.head.getArray(0).getStruct(0, 1).getArray(0)
          .getStruct(0, 1).getString(0) === "x")

        val mapInObjSchema =
          """message root {
            |  optional group l (LIST) {
            |    repeated group element {
            |      optional group m (MAP) {
            |        repeated group key_value {
            |          required binary key (UTF8);
            |          optional group value {
            |            required binary str (UTF8);
            |          }
            |        }
            |      }
            |      required int32 num;
            |    }
            |  }
            |}
            |""".stripMargin
        val mapInObjPath = new Path(dir.toURI.toString, "legacy-list-map-obj.parquet").toString
        writeDirect(mapInObjPath, mapInObjSchema, { rc =>
          rc.message {
            rc.field("l", 0) {
              rc.group {
                rc.field("element", 0) {
                  rc.group {
                    rc.field("m", 0) {
                      rc.group {
                        rc.field("key_value", 0) {
                          rc.group {
                            rc.field("key", 0) { rc.addBinary(Binary.fromString("k")) }
                            rc.field("value", 1) {
                              rc.group {
                                rc.field("str", 0) { rc.addBinary(Binary.fromString("x")) }
                              }
                            }
                          }
                        }
                      }
                    }
                    rc.field("num", 1) { rc.addInteger(1) }
                  }
                }
              }
            }
          }
        })
        val mapInObjReq = StructType(Seq(StructField(
          "l",
          ArrayType(SqlObjectType(Array(StructField("m", MapType(StringType, innerObject))))))))
        val mapInObjRows = readListRows(mapInObjPath, mapInObjReq)
        assert(mapInObjRows.head.getArray(0).getStruct(0, 1).getMap(0)
          .valueArray().getStruct(0, 1).getString(0) === "x")
      }
    }
  }

  test("Parquet field-ID read fails when only OBJECT fields carry field IDs and file has none") {
    import ParquetCompatibilityTest._
    val parquetSchema =
      """message root {
        |  optional group o {
        |    optional int32 x;
        |  }
        |}
        |""".stripMargin
    val idMeta = new MetadataBuilder().putLong(ParquetUtils.FIELD_ID_METADATA_KEY, 1L).build()
    val objectSchema = StructType(Seq(
      StructField("o", SqlObjectType(Array(StructField("x", IntegerType, true, idMeta))))))
    val fileStructSchema = StructType(Seq(
      StructField("o", StructType(Seq(StructField("x", IntegerType))))))

    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "no-field-id.parquet").toString
      writeDirect(path, parquetSchema, { rc =>
        rc.message {
          rc.field("o", 0) {
            rc.group {
              rc.field("x", 0) { rc.addInteger(42) }
            }
          }
        }
      })

      withSQLConf(
        SQLConf.OBJECT_TYPE_ENABLED.key -> "true",
        SQLConf.PARQUET_FIELD_ID_READ_ENABLED.key -> "true",
        SQLConf.IGNORE_MISSING_PARQUET_FIELD_ID.key -> "false",
        SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
        val conf = spark.sessionState.newHadoopConf()
        val filePath = new Path(path)
        val file = PartitionedFile(
          InternalRow.empty,
          SparkPath.fromPathString(path),
          0,
          filePath.getFileSystem(conf).getFileStatus(filePath).getLen)
        val reader = new ParquetFileFormat().buildReaderWithPartitionValues(
          spark,
          fileStructSchema,
          new StructType(),
          objectSchema,
          Nil,
          Map(FileFormat.OPTION_RETURNING_BATCH -> "false"),
          conf)
        val e = intercept[Exception] {
          reader(file).toSeq
        }
        assert(e.getMessage.contains("Spark read schema expects field Ids"))
      }
    }
  }

  test("SPARK-60321: string writer reuses the backing array of a UTF8String slice") {
    val bytes = "prefix-value-suffix".getBytes(UTF_8)
    Seq(0 -> "prefix", 7 -> "value").foreach { case (offset, expected) =>
      val consumer = mock(classOf[RecordConsumer])
      val support = new ParquetWriteSupport
      support.init(parquetWriterConf(new StructType().add("text", StringType)))
      support.prepareForWrite(consumer)
      support.write(InternalRow(UTF8String.fromBytes(bytes, offset, expected.length)))

      val argument = ArgumentCaptor.forClass(classOf[Binary])
      verify(consumer).addBinary(argument.capture())
      val binary = argument.getValue
      assert(binary.isBackingBytesReused)
      assert(binary.toByteBuffer.array() eq bytes)
      assert(binary.toStringUsingUTF8 == expected)
    }
  }

  for {
    storage <- Seq("array", "slice", "offheap")
    dictionary <- Seq("off", "on", "fallback")
    version <- ParquetProperties.WriterVersion.values()
  } {
    test(s"SPARK-60321: strings with reused $storage memory, " +
        s"dictionary $dictionary, writer $version") {
      val expected = reusedStringTestValues
      val offHeap = storage == "offheap"
      withTempPath { dir =>
        val conf = parquetWriterConf(new StructType().add("text", StringType))
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        val padding = 13
        val shared = new Array[Byte](64 * 1024)
        val address = if (offHeap) Platform.allocateMemory(shared.length) else 0L
        try {
          // Surround each payload with sentinel bytes, so that an off-by-one offset or length
          // corrupts the output instead of silently passing.
          Arrays.fill(shared, '!'.toByte)
          if (offHeap) {
            Platform.setMemory(address, '!'.toByte, shared.length)
          }
          val writer = new InternalRowParquetWriterBuilder(HadoopOutputFile.fromPath(path, conf))
            .withConf(conf)
            .withWriterVersion(version)
            .withCompressionCodec(SNAPPY)
            .withDictionaryEncoding(dictionary != "off")
            .withDictionaryPageSize(if (dictionary == "fallback") 4096 else 1024 * 1024)
            .withPageRowCountLimit(64)
            .withMinRowCountForPageSizeCheck(1)
            .withMaxRowCountForPageSizeCheck(64)
            .build()
          try {
            expected.foreach { text =>
              if (text == null) {
                writer.write(InternalRow(null))
              } else {
                // Each case writes into the storage it exercises and then overwrites just the
                // range it wrote: retained values must survive the producer reusing its storage.
                val bytes = text.getBytes(UTF_8)
                storage match {
                  case "array" =>
                    writer.write(InternalRow(UTF8String.fromBytes(bytes)))
                    Arrays.fill(bytes, '?'.toByte)
                  case "slice" =>
                    System.arraycopy(bytes, 0, shared, padding, bytes.length)
                    writer.write(InternalRow(UTF8String.fromBytes(shared, padding, bytes.length)))
                    Arrays.fill(shared, padding, padding + bytes.length, '?'.toByte)
                  case "offheap" =>
                    Platform.copyMemory(
                      bytes, Platform.BYTE_ARRAY_OFFSET, null, address + padding, bytes.length)
                    writer.write(
                      InternalRow(UTF8String.fromAddress(null, address + padding, bytes.length)))
                    Platform.setMemory(address + padding, '?'.toByte, bytes.length)
                }
              }
            }
          } finally {
            writer.close()
          }
        } finally {
          if (offHeap) {
            Platform.freeMemory(address)
          }
        }

        withAllParquetReaders {
          checkAnswer(spark.read.parquet(dir.toString), expected.map(Row(_)))
        }
        val reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))
        try {
          val blocks = reader.getFooter.getBlocks
          assert(blocks.size() == 1)
          val column = blocks.get(0).getColumns.get(0)
          val encodings = column.getEncodingStats
          assert(encodings.hasDictionaryEncodedPages == (dictionary != "off"))
          assert(encodings.hasNonDictionaryEncodedPages == (dictionary != "on"))
          val ordering: Ordering[Binary] =
            Ordering.comparatorToOrdering(UNSIGNED_LEXICOGRAPHICAL_BINARY_COMPARATOR)
          val values = expected.filter(_ != null).distinct.map(Binary.fromString)
          assert(column.getStatistics.genericGetMin == values.min(ordering))
          assert(column.getStatistics.genericGetMax == values.max(ordering))
          assert(column.getStatistics.getNumNulls == expected.count(_ == null))
        } finally {
          reader.close()
        }
      }
    }
  }

  test("SPARK-36182: TimestampNTZ") {
    withSQLConf(SQLConf.PARQUET_INFER_TIMESTAMP_NTZ_ENABLED.key -> "true") {
      val data = Seq("2021-01-01T00:00:00", "1970-07-15T01:02:03.456789")
        .map(ts => Tuple1(LocalDateTime.parse(ts)))
      withAllParquetReaders {
        checkParquetFile(data)
      }
    }
  }

  test("Read TimestampNTZ and TimestampLTZ for various logical TIMESTAMP types") {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 timestamp_ltz_millis_depr(TIMESTAMP_MILLIS);
        |  required int64 timestamp_ltz_micros_depr(TIMESTAMP_MICROS);
        |  required int64 timestamp_ltz_millis(TIMESTAMP(MILLIS,true));
        |  required int64 timestamp_ltz_micros(TIMESTAMP(MICROS,true));
        |  required int64 timestamp_ntz_millis(TIMESTAMP(MILLIS,false));
        |  required int64 timestamp_ntz_micros(TIMESTAMP(MICROS,false));
        |}
      """.stripMargin)

    for (dictEnabled <- Seq(true, false)) {
      withTempDir { dir =>
        val tablePath = new Path(s"${dir.getCanonicalPath}/timestamps.parquet")
        val numRecords = 100

        val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = dictEnabled)
        (0 until numRecords).foreach { i =>
          val record = new SimpleGroup(schema)
          for (group <- Seq(0, 2, 4)) {
            record.add(group, 1000L) // millis
            record.add(group + 1, 1000000L) // micros
          }
          writer.write(record)
        }
        writer.close

        for (inferTimestampNTZ <- Seq(true, false)) {
          withSQLConf(SQLConf.PARQUET_INFER_TIMESTAMP_NTZ_ENABLED.key -> s"$inferTimestampNTZ") {
            val timestampNTZType = if (inferTimestampNTZ) TimestampNTZType else TimestampType

            withAllParquetReaders {
              val df = spark.read.parquet(tablePath.toString)
              assertResult(df.schema) {
                StructType(
                  StructField("timestamp_ltz_millis_depr", TimestampType, nullable = true) ::
                  StructField("timestamp_ltz_micros_depr", TimestampType, nullable = true) ::
                  StructField("timestamp_ltz_millis", TimestampType, nullable = true) ::
                  StructField("timestamp_ltz_micros", TimestampType, nullable = true) ::
                  StructField("timestamp_ntz_millis", timestampNTZType, nullable = true) ::
                  StructField("timestamp_ntz_micros", timestampNTZType, nullable = true) ::
                  Nil
                )
              }

              val ltz_value = new java.sql.Timestamp(1000L)
              val ntz_value = LocalDateTime.of(1970, 1, 1, 0, 0, 1)

              val exp = if (inferTimestampNTZ) {
                (0 until numRecords).map { _ =>
                  (ltz_value, ltz_value, ltz_value, ltz_value, ntz_value, ntz_value)
                }.toDF()
              } else {
                (0 until numRecords).map { _ =>
                  (ltz_value, ltz_value, ltz_value, ltz_value, ltz_value, ltz_value)
                }.toDF()
              }

              checkAnswer(df, exp)
            }
          }
        }
      }
    }
  }

  test("Write TimestampNTZ type") {
    // The configuration PARQUET_INFER_TIMESTAMP_NTZ_ENABLED doesn't affect the behavior of writes.
    Seq(true, false).foreach { inferTimestampNTZ =>
      withSQLConf(SQLConf.PARQUET_INFER_TIMESTAMP_NTZ_ENABLED.key -> inferTimestampNTZ.toString) {
        withTempPath { dir =>
          val data = Seq(LocalDateTime.parse("2021-01-01T00:00:00")).toDF("col")
          data.write.parquet(dir.getCanonicalPath)
          assertResult(spark.read.parquet(dir.getCanonicalPath).schema) {
            StructType(
              StructField("col", TimestampNTZType, nullable = true) ::
                Nil
            )
          }
        }
      }
    }
  }

  testStandardAndLegacyModes("fixed-length decimals") {
    def makeDecimalRDD(decimal: DecimalType): DataFrame = {
      spark
        .range(1000)
        // Parquet doesn't allow column names with spaces, have to add an alias here.
        // Minus 500 here so that negative decimals are also tested.
        .select((($"id" - 500) / 100.0) cast decimal as Symbol("dec"))
        .coalesce(1)
    }

    var combinations = Seq((5, 2), (1, 0), (18, 10), (18, 17), (19, 0), (38, 37))
    // If ANSI mode is on, the combination (1, 1) will cause a runtime error. Otherwise, the
    // decimal RDD contains all null values and should be able to read back from Parquet.
    if (!SQLConf.get.ansiEnabled) {
      combinations = combinations++ Seq((1, 1))
    }
    for ((precision, scale) <- combinations) {
      withTempPath { dir =>
        val data = makeDecimalRDD(DecimalType(precision, scale))
        data.write.parquet(dir.getCanonicalPath)
        readParquetFile(dir.getCanonicalPath) { df => {
          checkAnswer(df, data.collect().toSeq)
        }}
      }
    }
  }

  test("date type") {
    def makeDateRDD(): DataFrame =
      sparkContext
        .parallelize(0 to 1000)
        .map(i => Tuple1(DateTimeUtils.toJavaDate(i)))
        .toDF()
        .select($"_1")

    withTempPath { dir =>
      val data = makeDateRDD()
      data.write.parquet(dir.getCanonicalPath)
      readParquetFile(dir.getCanonicalPath) { df =>
        checkAnswer(df, data.collect().toSeq)
      }
    }
  }

  test("SPARK-54220: NullType") {
    val data = (1 to 5)
      .map(_ => Row(null, Row(null, null), Seq(null, null), Map(Row(null) -> null))).asJava
    val dataSchema = new StructType()
      .add("_1", NullType)
      .add("_2", new StructType()
        .add("_1", NullType)
        .add("_2", NullType))
      .add("_3", ArrayType(NullType, containsNull = true))
      .add("_4", MapType(new StructType().add("_1", NullType), NullType, valueContainsNull = true))
    val expected = data.asScala.toArray

    withAllParquetWriters {
      withTempPath { path =>
        val file = path.getCanonicalPath
        spark.createDataFrame(data, dataSchema).write.parquet(file)

        withAllParquetReaders {
          val df = spark.read.parquet(file)
          checkAnswer(df, expected)
        }
      }
    }
  }

  testStandardAndLegacyModes("map") {
    val data = (1 to 4).map(i => Tuple1(Map(i -> s"val_$i")))
    checkParquetFile(data)
  }

  testStandardAndLegacyModes("array") {
    val data = (1 to 4).map(i => Tuple1(Seq(i, i + 1)))
    checkParquetFile(data)
  }

  testStandardAndLegacyModes("array and double") {
    val data = (1 to 4).map(i => (i.toDouble, Seq(i.toDouble, (i + 1).toDouble)))
    checkParquetFile(data)
  }

  testStandardAndLegacyModes("struct") {
    val data = (1 to 4).map(i => Tuple1((i, s"val_$i")))
    withParquetDataFrame(data) { df =>
      // Structs are converted to `Row`s
      checkAnswer(df, data.map { case Tuple1(struct) =>
        Row(Row(struct.productIterator.toSeq: _*))
      })
    }
  }

  testStandardAndLegacyModes("array of struct") {
    val data = (1 to 4).map { i =>
      Tuple1(
        Seq(
          Tuple1(s"1st_val_$i"),
          Tuple1(s"2nd_val_$i")
        )
      )
    }
    withParquetDataFrame(data) { df =>
      // Structs are converted to `Row`s
      checkAnswer(df, data.map { case Tuple1(array) =>
        Row(array.map(struct => Row(struct.productIterator.toSeq: _*)))
      })
    }
  }

  testStandardAndLegacyModes("array of nested struct") {
    val data = (1 to 4).map { i =>
      Tuple1(
        Seq(
          Tuple1(
            Tuple1(s"1st_val_$i")),
          Tuple1(
            Tuple1(s"2nd_val_$i"))
        )
      )
    }
    withParquetDataFrame(data) { df =>
      // Structs are converted to `Row`s
      checkAnswer(df, data.map { case Tuple1(array) =>
        Row(array.map { case Tuple1(Tuple1(str)) => Row(Row(str))})
      })
    }
  }

  testStandardAndLegacyModes("nested struct with array of array as field") {
    val data = (1 to 4).map(i => Tuple1((i, Seq(Seq(s"val_$i")))))
    withParquetDataFrame(data) { df =>
      // Structs are converted to `Row`s
      checkAnswer(df, data.map { case Tuple1(struct) =>
        Row(Row(struct.productIterator.toSeq: _*))
      })
    }
  }

  testStandardAndLegacyModes("nested map with struct as key type") {
    val data = (1 to 4).map { i =>
      Tuple1(
        Map(
          (i, s"kA_$i") -> s"vA_$i",
          (i, s"kB_$i") -> s"vB_$i"
        )
      )
    }
    withParquetDataFrame(data) { df =>
      // Structs are converted to `Row`s
      checkAnswer(df, data.map { case Tuple1(m) =>
        Row(m.map { case (k, v) => Row(k.productIterator.toSeq: _*) -> v })
      })
    }
  }

  testStandardAndLegacyModes("nested map with struct as value type") {
    val data = (1 to 4).map { i =>
      Tuple1(
        Map(
          s"kA_$i" -> ((i, s"vA_$i")),
          s"kB_$i" -> ((i, s"vB_$i"))
        )
      )
    }
    withParquetDataFrame(data) { df =>
      // Structs are converted to `Row`s
      checkAnswer(df, data.map { case Tuple1(m) =>
        Row(m.transform((_, struct) => Row(struct.productIterator.toSeq: _*)))
      })
    }
  }

  test("nulls") {
    val allNulls = (
      null.asInstanceOf[java.lang.Boolean],
      null.asInstanceOf[Integer],
      null.asInstanceOf[java.lang.Long],
      null.asInstanceOf[java.lang.Float],
      null.asInstanceOf[java.lang.Double])

    withParquetDataFrame(allNulls :: Nil) { df =>
      val rows = df.collect()
      assert(rows.length === 1)
      assert(rows.head === Row(Seq.fill(5)(null): _*))
    }
  }

  test("nones") {
    val allNones = (
      None.asInstanceOf[Option[Int]],
      None.asInstanceOf[Option[Long]],
      None.asInstanceOf[Option[String]])

    withParquetDataFrame(allNones :: Nil) { df =>
      val rows = df.collect()
      assert(rows.length === 1)
      assert(rows.head === Row(Seq.fill(3)(null): _*))
    }
  }

  test("vectorized reader: array") {
    val data = Seq(
      Tuple1(null),
      Tuple1(Seq()),
      Tuple1(Seq("a", "b", "c")),
      Tuple1(Seq(null))
    )

    withParquetFile(data) { file =>
      readParquetFile(file) { df =>
        checkAnswer(df.sort("_1"),
          Row(null) :: Row(Seq()) :: Row(Seq(null)) :: Row(Seq("a", "b", "c")) :: Nil
        )
      }
    }
  }

  test("vectorized reader: missing array") {
    Seq(true, false).foreach { offheapEnabled =>
      withSQLConf(
          SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
          SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offheapEnabled.toString) {
        val data = Seq(
          Tuple1(null),
          Tuple1(Seq()),
          Tuple1(Seq("a", "b", "c")),
          Tuple1(Seq(null))
        )

        val readSchema = new StructType().add("_2", new ArrayType(
          new StructType().add("a", LongType, nullable = true),
          containsNull = true)
        )

        withParquetFile(data) { file =>
          checkAnswer(spark.read.schema(readSchema).parquet(file),
            Row(null) :: Row(null) :: Row(null) :: Row(null) :: Nil
          )
        }
      }
    }
  }

  test("vectorized reader: array of array") {
    val data = Seq(
      Tuple1(Seq(Seq(0, 1), Seq(2, 3))),
      Tuple1(Seq(Seq(4, 5), Seq(6, 7)))
    )

    withParquetFile(data) { file =>
      readParquetFile(file) { df =>
        checkAnswer(df.sort("_1"),
          Row(Seq(Seq(0, 1), Seq(2, 3))) :: Row(Seq(Seq(4, 5), Seq(6, 7))) :: Nil
        )
      }
    }
  }

  test("vectorized reader: struct of array") {
    val data = Seq(
      Tuple1(Tuple2("a", null)),
      Tuple1(null),
      Tuple1(Tuple2(null, null)),
      Tuple1(Tuple2(null, Seq("b", "c"))),
      Tuple1(Tuple2("d", Seq("e", "f"))),
      Tuple1(null)
    )

    withParquetFile(data) { file =>
      readParquetFile(file) { df =>
        checkAnswer(df,
          Row(Row("a", null)) :: Row(null) :: Row(Row(null, null)) ::
              Row(Row(null, Seq("b", "c"))) :: Row(Row("d", Seq("e", "f"))) :: Row(null) :: Nil
        )
      }
    }
  }

  test("vectorized reader: array of struct") {
    val data = Seq(
      Tuple1(null),
      Tuple1(Seq()),
      Tuple1(Seq(Tuple2("a", null), Tuple2(null, "b"))),
      Tuple1(Seq(null)),
      Tuple1(Seq(Tuple2(null, null), Tuple2("c", null), null)),
      Tuple1(Seq())
    )

    withParquetFile(data) { file =>
      readParquetFile(file) { df =>
        checkAnswer(df,
          Row(null) ::
              Row(Seq()) ::
              Row(Seq(Row("a", null), Row(null, "b"))) ::
              Row(Seq(null)) ::
              Row(Seq(Row(null, null), Row("c", null), null)) ::
              Row(Seq()) ::
              Nil)
      }
    }
  }


  test("vectorized reader: array of nested struct") {
    val data = Seq(
      Tuple1(Tuple2("a", null)),
      Tuple1(Tuple2("b", Seq(Tuple2("c", "d")))),
      Tuple1(null),
      Tuple1(Tuple2("e", Seq(Tuple2("f", null), Tuple2(null, "g")))),
      Tuple1(Tuple2(null, null)),
      Tuple1(Tuple2(null, Seq(null))),
      Tuple1(Tuple2(null, Seq(Tuple2(null, null), Tuple2("h", null), null))),
      Tuple1(Tuple2("i", Seq())),
      Tuple1(null)
    )

    withParquetFile(data) { file =>
      readParquetFile(file) { df =>
        checkAnswer(df,
          Row(Row("a", null)) ::
              Row(Row("b", Seq(Row("c", "d")))) ::
              Row(null) ::
              Row(Row("e", Seq(Row("f", null), Row(null, "g")))) ::
              Row(Row(null, null)) ::
              Row(Row(null, Seq(null))) ::
              Row(Row(null, Seq(Row(null, null), Row("h", null), null))) ::
              Row(Row("i", Seq())) ::
              Row(null) ::
              Nil)
      }
    }
  }

  test("vectorized reader: required array with required elements") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path, expected: Seq[Seq[String]]): Unit = {
        val schemaStr =
          """message spark_schema {
            |  required group _1 (LIST) {
            |    repeated group list {
            |      required binary element (UTF8);
            |    }
            |  }
            |}
             """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)
        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        val factory = new SimpleGroupFactory(schema)
        expected.foreach { values =>
          val group = factory.newGroup()
          val list = group.addGroup(0)
          values.foreach { value =>
            list.addGroup(0).append("element", value)
          }
          writer.write(group)
        }
        writer.close()
      }

      // write the following into the Parquet file:
      //   0: [ "a", "b" ]
      //   1: [ ]
      //   2: [ "c", "d" ]
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        val expected = Seq(Seq("a", "b"), Seq(), Seq("c", "d"))
        makeRawParquetFile(path, expected)
        readParquetFile(path.toString) { df => checkAnswer(df, expected.map(Row(_))) }
      }
    }
  }

  test("vectorized reader: optional array with required elements") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path, expected: Seq[Seq[String]]): Unit = {
        val schemaStr =
          """message spark_schema {
            |  optional group _1 (LIST) {
            |    repeated group list {
            |      required binary element (UTF8);
            |    }
            |  }
            |}
             """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)
        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        val factory = new SimpleGroupFactory(schema)
        expected.foreach { values =>
          val group = factory.newGroup()
          if (values != null) {
            val list = group.addGroup(0)
            values.foreach { value =>
              list.addGroup(0).append("element", value)
            }
          }
          writer.write(group)
        }
        writer.close()
      }

      // write the following into the Parquet file:
      //   0: [ "a", "b" ]
      //   1: null
      //   2: [ "c", "d" ]
      //   3: [ ]
      //   4: [ "e", "f" ]
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        val expected = Seq(Seq("a", "b"), null, Seq("c", "d"), Seq(), Seq("e", "f"))
        makeRawParquetFile(path, expected)
        readParquetFile(path.toString) { df => checkAnswer(df, expected.map(Row(_))) }
      }
    }
  }

  test("vectorized reader: required array with optional elements") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path, expected: Seq[Seq[String]]): Unit = {
        val schemaStr =
          """message spark_schema {
            |  required group _1 (LIST) {
            |    repeated group list {
            |      optional binary element (UTF8);
            |    }
            |  }
            |}
             """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)
        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        val factory = new SimpleGroupFactory(schema)
        expected.foreach { values =>
          val group = factory.newGroup()
          if (values != null) {
            val list = group.addGroup(0)
            values.foreach { value =>
              val group = list.addGroup(0)
              if (value != null) group.append("element", value)
            }
          }
          writer.write(group)
        }
        writer.close()
      }

      // write the following into the Parquet file:
      //   0: [ "a", null ]
      //   3: [ ]
      //   4: [ null, "b" ]
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        val expected = Seq(Seq("a", null), Seq(), Seq(null, "b"))
        makeRawParquetFile(path, expected)
        readParquetFile(path.toString) { df => checkAnswer(df, expected.map(Row(_))) }
      }
    }
  }

  test("vectorized reader: required array with legacy format") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path, expected: Seq[Seq[String]]): Unit = {
        val schemaStr =
          """message spark_schema {
            |  repeated binary element (UTF8);
            |}
             """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)
        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        val factory = new SimpleGroupFactory(schema)
        expected.foreach { values =>
          val group = factory.newGroup()
          values.foreach(group.append("element", _))
          writer.write(group)
        }
        writer.close()
      }

      // write the following into the Parquet file:
      //   0: [ "a", "b" ]
      //   3: [ ]
      //   4: [ "c", "d" ]
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        val expected = Seq(Seq("a", "b"), Seq(), Seq("c", "d"))
        makeRawParquetFile(path, expected)
        readParquetFile(path.toString) { df => checkAnswer(df, expected.map(Row(_))) }
      }
    }
  }

  test("SPARK-59598: map lookup skips a null key") {
    Seq(true, false).foreach { dictionaryEnabled =>
      // The Parquet spec requires the key field of a map, but files that make it optional
      // exist, and Spark reads a null key from them.
      val schema = MessageTypeParser.parseMessageType(
        """message spark_schema {
          |  required int64 id;
          |  optional group m (MAP) {
          |    repeated group key_value {
          |      optional int32 key;
          |      required int32 value;
          |    }
          |  }
          |}
        """.stripMargin)
      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        val writer = createParquetWriter(schema, path, dictionaryEnabled)
        val factory = new SimpleGroupFactory(schema)
        // write the following into the Parquet file:
        //   0: {null: 10, 1: 20}
        //   1: {null: 10, 0: 99}
        //   2: {7: 70}
        //   3: {null: 33}
        Seq(
          0L -> Seq(None -> 10, Some(1) -> 20),
          1L -> Seq(None -> 10, Some(0) -> 99),
          2L -> Seq(Some(7) -> 70),
          3L -> Seq(None -> 33)).foreach { case (id, entries) =>
          val group = factory.newGroup().append("id", id)
          val map = group.addGroup("m")
          entries.foreach { case (key, value) =>
            val entry = map.addGroup("key_value")
            key.foreach(entry.append("key", _))
            entry.append("value", value)
          }
          writer.write(group)
        }
        writer.close()

        // With a batch size of 1 every row is a new batch over reused vectors, so the slot of
        // the null key in row 3 still holds the key 7 of row 2: the lookup must test the null
        // bit rather than read the slot. The row-based reader, a scan outside whole-stage codegen
        // and an exchange all copy the map before the lookup, and must keep the null bit.
        for {
          (vectorized, batchSize) <- Seq((true, 4096), (true, 1), (false, 4096))
          wholeStage <- Seq(true, false)
          factoryMode <- Seq("CODEGEN_ONLY", "NO_CODEGEN")
          exchange <- Seq(true, false)
        } {
          withClue(s"vectorized=$vectorized, batchSize=$batchSize, wholeStage=$wholeStage, " +
              s"factoryMode=$factoryMode, exchange=$exchange: ") {
            withSQLConf(
                SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> vectorized.toString,
                SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> batchSize.toString,
                SQLConf.WHOLESTAGE_CODEGEN_ENABLED.key -> wholeStage.toString,
                SQLConf.CODEGEN_FACTORY_MODE.key -> factoryMode) {
              val read = spark.read.parquet(path.toString)
              val df = if (exchange) read.repartition(2) else read
              checkAnswer(
                df.selectExpr("id", "m[0]", "m[1]", "m[7]", "element_at(m, 0)"),
                Seq(
                  Row(0L, null, 20, null, null),
                  Row(1L, 99, null, null, 99),
                  Row(2L, null, null, 70, null),
                  Row(3L, null, null, null, null)))
              checkError(
                exception = intercept[SparkRuntimeException] {
                  df.selectExpr("to_json(m)").collect()
                },
                condition = "NULL_MAP_KEY")
            }
          }
        }
      }
    }
  }

  test("vectorized reader: struct") {
    val data = Seq(
      Tuple1(null),
      Tuple1((1, "a")),
      Tuple1((2, null)),
      Tuple1((3, "b")),
      Tuple1(null)
    )

    withParquetFile(data) { file =>
      readParquetFile(file) { df =>
        checkAnswer(df.sort("_1"),
          Row(null) :: Row(null) :: Row(Row(1, "a")) :: Row(Row(2, null)) :: Row(Row(3, "b")) :: Nil
        )
      }
    }
  }

  gridTest("Read external file with UNKNOWN type annotation")(
    Seq(true, false)
  ) { respectUnknown =>
    withSQLConf(
      SQLConf.PARQUET_READER_RESPECT_UNKNOWN_TYPE_ANNOTATION.key ->
        respectUnknown.toString
    ) {
      withAllParquetReaders {
        // Parquet file column void_col has physical type INT32 and logical type UNKNOWN and was
        // not written by Spark, so this goes through Parquet --> Spark type conversion.
        val df = readResourceParquetFile("test-data/void_in_parquet.parquet")
        val inferredType = df.schema("void_col").dataType
        val expected = if (respectUnknown) NullType else IntegerType
        assert(inferredType == expected)
      }
    }
  }

  test("vectorized reader: missing all struct fields") {
    for {
      offheapEnabled <- Seq(true, false)
      returnNullStructIfAllFieldsMissing <- Seq(true, false)
    } {
      withSQLConf(
          SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
          SQLConf.LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING.key ->
              returnNullStructIfAllFieldsMissing.toString,
          SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offheapEnabled.toString) {
        val data = Seq(
          Tuple1((1, "a")),
          Tuple1((2, null)),
          Tuple1(null)
        )

        val readSchema = new StructType().add("_1",
          new StructType()
              .add("_3", IntegerType, nullable = true)
              .add("_4", LongType, nullable = true),
          nullable = true)

        val expectedAnswer = if (!returnNullStructIfAllFieldsMissing) {
          Row(Row(null, null)) :: Row(Row(null, null)) :: Row(null) :: Nil
        } else {
          Row(null) :: Row(null) :: Row(null) :: Nil
        }

        withParquetFile(data) { file =>
          val df = spark.read.schema(readSchema).parquet(file)
          val scanNode = df.queryExecution.executedPlan.collectLeaves().head
          VerifyNoAdditionalScanOutputExec(scanNode).execute().collect()
          checkAnswer(df, expectedAnswer)
        }
      }
    }
  }

  test("SPARK-53535: vectorized reader: missing all struct fields, struct with complex fields") {
    val data = Seq(
      Row(Row(Seq(11, 12, null, 14), Row("21", 22), Row(true)), 100),
      Row(Row(Seq(11, 12, null, 14), Row("21", 22), Row(false)), 100),
      Row(null, 100)
    )

    val tableSchema = new StructType()
      .add("_1", new StructType()
        .add("_1", ArrayType(IntegerType, containsNull = true))
        .add("_2", new StructType()
          .add("_1", StringType)
          .add("_2", IntegerType))
        .add("_3", new StructType()
          .add("_1", BooleanType)))
      .add("_2", IntegerType)

    val readSchema = new StructType()
      .add("_1", new StructType()
        .add("_101", IntegerType)
        .add("_102", LongType))

    withTempPath { path =>
      val file = path.getCanonicalPath
      spark.createDataFrame(data.asJava, tableSchema).write.partitionBy("_2").parquet(file)

      for {
        offheapEnabled <- Seq(true, false)
        returnNullStructIfAllFieldsMissing <- Seq(true, false)
      } {
        withSQLConf(
          SQLConf.LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING.key ->
            returnNullStructIfAllFieldsMissing.toString,
          SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
          SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offheapEnabled.toString
        ) {
          val expectedAnswer = if (!returnNullStructIfAllFieldsMissing) {
            Row(Row(null, null), 100) :: Row(Row(null, null), 100) :: Row(null, 100) :: Nil
          } else {
            Row(null, 100) :: Row(null, 100) :: Row(null, 100) :: Nil
          }

          withAllParquetReaders {
            val df = spark.read.schema(readSchema).parquet(file)
            val scanNode = df.queryExecution.executedPlan.collectLeaves().head
            if (scanNode.supportsColumnar) {
              VerifyNoAdditionalScanOutputExec(scanNode).execute().collect()
            }
            checkAnswer(df, expectedAnswer)
          }
        }
      }
    }
  }

  test("SPARK-53535: vectorized reader: missing all struct fields, struct with map field only") {
    val data = Seq(
      Row(Row(Map("key1" -> 1)), 100),
      Row(Row(Map("key2" -> 2)), 100),
      Row(null, 100)
    )

    val tableSchema = new StructType()
      .add("_1", new StructType()
        .add("_1", MapType(StringType, IntegerType, valueContainsNull = true)))
      .add("_2", IntegerType)

    val readSchema = new StructType()
      .add("_1", new StructType()
        .add("_101", IntegerType))

    withTempPath { path =>
      val file = path.getCanonicalPath
      spark.createDataFrame(data.asJava, tableSchema).write.partitionBy("_2").parquet(file)

      for {
        offheapEnabled <- Seq(true, false)
        returnNullStructIfAllFieldsMissing <- Seq(true, false)
      } {
        withSQLConf(
            SQLConf.LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING.key ->
              returnNullStructIfAllFieldsMissing.toString,
            SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
            SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offheapEnabled.toString
        ) {
          val expectedAnswer = if (!returnNullStructIfAllFieldsMissing) {
            Row(Row(null), 100) :: Row(Row(null), 100) :: Row(null, 100) :: Nil
          } else {
            Row(null, 100) :: Row(null, 100) :: Row(null, 100) :: Nil
          }

          withAllParquetReaders {
            checkAnswer(spark.read.schema(readSchema).parquet(file), expectedAnswer)
          }
        }
      }
    }
  }

  test("SPARK-53535: vectorized reader: missing all struct fields, " +
      "struct with cheap map and more expensive array field") {
    val data = Seq(
      Row(Row(Map(false -> Row("expensive", 1)), Seq("test1")), 100),
      Row(Row(Map(true -> Row("expensive", 2)), Seq("test2")), 100),
      Row(null, 100)
    )

    val tableSchema = new StructType()
      .add("_1", new StructType()
        .add("_1", MapType(
          BooleanType,
          new StructType()
            .add("_1", StringType)
            .add("_2", IntegerType),
          valueContainsNull = true))
        .add("_2", ArrayType(StringType, containsNull = true)))
      .add("_2", IntegerType)

    val readSchema = new StructType()
      .add("_1", new StructType()
        .add("_101", IntegerType))

    withTempPath { path =>
      val file = path.getCanonicalPath
      spark.createDataFrame(data.asJava, tableSchema).write.partitionBy("_2").parquet(file)

      for {
        offheapEnabled <- Seq(true, false)
        returnNullStructIfAllFieldsMissing <- Seq(true, false)
      } {
        withSQLConf(
            SQLConf.LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING.key ->
              returnNullStructIfAllFieldsMissing.toString,
            SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
            SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offheapEnabled.toString
        ) {
          val expectedAnswer = if (!returnNullStructIfAllFieldsMissing) {
            Row(Row(null), 100) :: Row(Row(null), 100) :: Row(null, 100) :: Nil
          } else {
            Row(null, 100) :: Row(null, 100) :: Row(null, 100) :: Nil
          }

          withAllParquetReaders {
            checkAnswer(spark.read.schema(readSchema).parquet(file), expectedAnswer)
          }
        }
      }
    }
  }

  test("SPARK-54220: vectorized reader: missing all struct fields, struct with NullType only") {
    val data = Seq(
      Tuple1((null, null)),
      Tuple1((null, null)),
      Tuple1(null)
    )
    val readSchema = new StructType().add("_1",
      new StructType()
          .add("_3", IntegerType, nullable = true)
          .add("_4", StringType, nullable = true),
      nullable = true)
    val expectedAnswer = Row(Row(null, null)) :: Row(Row(null, null)) :: Row(null) :: Nil

    withParquetFile(data) { file =>
      for (offheapEnabled <- Seq(true, false)) {
        withSQLConf(
            SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
            SQLConf.LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING.key -> "false",
            SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offheapEnabled.toString) {
          withAllParquetReaders {
            val df = spark.read.schema(readSchema).parquet(file)
            val scanNode = df.queryExecution.executedPlan.collectLeaves().head
            if (scanNode.supportsColumnar) {
              VerifyNoAdditionalScanOutputExec(scanNode).execute().collect()
            }
            checkAnswer(df, expectedAnswer)
          }
        }
      }
    }
  }

  test("vectorized reader: missing some struct fields") {
    Seq(true, false).foreach { offheapEnabled =>
      withSQLConf(
          SQLConf.PARQUET_VECTORIZED_READER_NESTED_COLUMN_ENABLED.key -> "true",
          SQLConf.COLUMN_VECTOR_OFFHEAP_ENABLED.key -> offheapEnabled.toString) {
        val data = Seq(
          Tuple1((1, "a")),
          Tuple1((2, null)),
          Tuple1(null)
        )

        val readSchema = new StructType().add("_1",
          new StructType()
              .add("_1", IntegerType, nullable = true)
              .add("_3", LongType, nullable = true),
          nullable = true)

        withParquetFile(data) { file =>
          checkAnswer(spark.read.schema(readSchema).parquet(file),
            Row(null) :: Row(Row(1, null)) :: Row(Row(2, null)) :: Nil
          )
        }
      }
    }
  }

  test("SPARK-34817: Support for unsigned Parquet logical types") {
    val parquetSchema = MessageTypeParser.parseMessageType(
      """message root {
        |  required INT32 a(UINT_8);
        |  required INT32 b(UINT_16);
        |  required INT32 c(UINT_32);
        |  required INT64 d(UINT_64);
        |}
      """.stripMargin)

    val expectedSparkTypes = Seq(ShortType, IntegerType, LongType, DecimalType.LongDecimal)

    withTempPath { location =>
      val path = new Path(location.getCanonicalPath)
      val conf = spark.sessionState.newHadoopConf()
      writeMetadata(parquetSchema, path, conf)
      val sparkTypes = spark.read.parquet(path.toString).schema.map(_.dataType)
      assert(sparkTypes === expectedSparkTypes)
    }
  }

  test("SPARK-11692 Support for Parquet logical types, JSON and BSON (embedded types)") {
    val parquetSchema = MessageTypeParser.parseMessageType(
      """message root {
        |  required binary a(JSON);
        |  required binary b(BSON);
        |}
      """.stripMargin)

    val expectedSparkTypes = Seq(StringType, BinaryType)

    withTempPath { location =>
      val path = new Path(location.getCanonicalPath)
      val conf = spark.sessionState.newHadoopConf()
      writeMetadata(parquetSchema, path, conf)
      val sparkTypes = spark.read.parquet(path.toString).schema.map(_.dataType)
      assert(sparkTypes === expectedSparkTypes)
    }
  }

  test("compression codec") {
    val hadoopConf = spark.sessionState.newHadoopConf()
    def compressionCodecFor(path: String, codecName: String): String = {
      val codecs = for {
        footer <- readAllFootersWithoutSummaryFiles(new Path(path), hadoopConf)
        block <- footer.getParquetMetadata.getBlocks.asScala
        column <- block.getColumns.asScala
      } yield column.getCodec.name()

      assert(codecs.distinct === Seq(codecName))
      codecs.head
    }

    val data = (0 until 10).map(i => (i, i.toString))

    def checkCompressionCodec(codec: ParquetCompressionCodec): Unit = {
      withSQLConf(SQLConf.PARQUET_COMPRESSION.key -> codec.name()) {
        withParquetFile(data) { path =>
          assertResult(spark.conf.get(SQLConf.PARQUET_COMPRESSION.key).toUpperCase(Locale.ROOT)) {
            compressionCodecFor(path, codec.name())
          }
        }
      }
    }

    // Checks default compression codec
    checkCompressionCodec(
      ParquetCompressionCodec.fromString(spark.conf.get(SQLConf.PARQUET_COMPRESSION.key)))

    ParquetCompressionCodec.availableCodecs.asScala.foreach(checkCompressionCodec(_))
  }

  private def createParquetWriter(
      schema: MessageType,
      path: Path,
      dictionaryEnabled: Boolean = false,
      pageSize: Int = 1024,
      dictionaryPageSize: Int = 1024): ParquetWriter[Group] = {
    val hadoopConf = spark.sessionState.newHadoopConf()

    ExampleParquetWriter
      .builder(path)
      .withDictionaryEncoding(dictionaryEnabled)
      .withType(schema)
      .withWriterVersion(PARQUET_1_0)
      .withCompressionCodec(ParquetCompressionCodec.GZIP.getCompressionCodec)
      .withRowGroupSize(1024L * 1024)
      .withPageSize(pageSize)
      .withDictionaryPageSize(dictionaryPageSize)
      .withConf(hadoopConf)
      .build()
  }

  test("SPARK-34859: test multiple pages with different sizes and nulls") {
    def makeRawParquetFile(
        path: Path,
        dictionaryEnabled: Boolean,
        n: Int,
        pageSize: Int): Seq[Option[Int]] = {
      val schemaStr =
        """
          |message root {
          |  optional boolean _1;
          |  optional int32   _2;
          |  optional int64   _3;
          |  optional float   _4;
          |  optional double  _5;
          |}
        """.stripMargin

      val schema = MessageTypeParser.parseMessageType(schemaStr)
      val writer = createParquetWriter(schema, path,
        dictionaryEnabled = dictionaryEnabled, pageSize = pageSize, dictionaryPageSize = pageSize)

      val rand = scala.util.Random
      val expected = (0 until n).map { i =>
        if (rand.nextBoolean()) {
          None
        } else {
          Some(i)
        }
      }
      expected.foreach { opt =>
        val record = new SimpleGroup(schema)
        opt match {
          case Some(i) =>
            record.add(0, i % 2 == 0)
            record.add(1, i)
            record.add(2, i.toLong)
            record.add(3, i.toFloat)
            record.add(4, i.toDouble)
          case _ =>
        }
        writer.write(record)
      }

      writer.close()
      expected
    }

    Seq(true, false).foreach { dictionaryEnabled =>
      Seq(64, 128, 89).foreach { pageSize =>
        withTempDir { dir =>
          val path = new Path(dir.toURI.toString, "part-r-0.parquet")
          val expected = makeRawParquetFile(path, dictionaryEnabled, 1000, pageSize)
          readParquetFile(path.toString) { df =>
            checkAnswer(df, expected.map {
              case None =>
                Row(null, null, null, null, null)
              case Some(i) =>
                Row(i % 2 == 0, i, i.toLong, i.toFloat, i.toDouble)
            })
          }
        }
      }
    }
  }

  test("read raw Parquet file") {
    def makeRawParquetFile(path: Path): Unit = {
      val schemaStr =
        """
          |message root {
          |  required boolean _1;
          |  required int32   _2;
          |  required int64   _3;
          |  required float   _4;
          |  required double  _5;
          |}
        """.stripMargin
      val schema = MessageTypeParser.parseMessageType(schemaStr)


      val writer = createParquetWriter(schema, path)

      (0 until 10).foreach { i =>
        val record = new SimpleGroup(schema)
        record.add(0, i % 2 == 0)
        record.add(1, i)
        record.add(2, i.toLong)
        record.add(3, i.toFloat)
        record.add(4, i.toDouble)
        writer.write(record)
      }

      writer.close()
    }

    withTempDir { dir =>
      val path = new Path(dir.toURI.toString, "part-r-0.parquet")
      makeRawParquetFile(path)
      readParquetFile(path.toString) { df =>
        checkAnswer(df, (0 until 10).map { i =>
          Row(i % 2 == 0, i, i.toLong, i.toFloat, i.toDouble) })
      }
    }
  }

  test("SPARK-34817: Read UINT_8/UINT_16/UINT_32 from parquet") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path): Unit = {
        val schemaStr =
          """message root {
            |  required INT32 a(UINT_8);
            |  required INT32 b(UINT_16);
            |  required INT32 c(UINT_32);
            |}
        """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)

        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        val factory = new SimpleGroupFactory(schema)
        (0 until 1000).foreach { i =>
          val group = factory.newGroup()
            .append("a", i % 100 + Byte.MaxValue)
            .append("b", i % 100 + Short.MaxValue)
            .append("c", i % 100 + Int.MaxValue)
          writer.write(group)
        }
        writer.close()
      }

      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path)
        readParquetFile(path.toString) { df =>
          checkAnswer(df, (0 until 1000).map { i =>
            Row(i % 100 + Byte.MaxValue,
              i % 100 + Short.MaxValue,
              i % 100 + Int.MaxValue.toLong)
          })
        }
      }
    }
  }

  test("SPARK-34817: Read UINT_64 as Decimal from parquet") {
    Seq(true, false).foreach { dictionaryEnabled =>
      def makeRawParquetFile(path: Path): Unit = {
        val schemaStr =
          """message root {
            |  required INT64 a(UINT_64);
            |}
        """.stripMargin
        val schema = MessageTypeParser.parseMessageType(schemaStr)

        val writer = createParquetWriter(schema, path, dictionaryEnabled)

        val factory = new SimpleGroupFactory(schema)
        // Original range retained to avoid regression
        (-500 until 500).foreach { i =>
          val group = factory.newGroup()
            .append("a", i % 100L)
          writer.write(group)
        }
        // Boundary values: zero, one, signed extremes interpreted as unsigned
        Seq(0L, 1L, Long.MaxValue, Long.MinValue, -2L, -1L).foreach { v =>
          val group = factory.newGroup().append("a", v)
          writer.write(group)
        }
        writer.close()
      }

      withTempDir { dir =>
        val path = new Path(dir.toURI.toString, "part-r-0.parquet")
        makeRawParquetFile(path)
        readParquetFile(path.toString) { df =>
          val originalExpected = (-500 until 500).map { i =>
            Row(new JBigDecimal(UnsignedLong.fromLongBits(i % 100L).bigIntegerValue()))
          }
          val boundaryExpected = Seq(0L, 1L, Long.MaxValue, Long.MinValue, -2L, -1L).map { v =>
            Row(new JBigDecimal(UnsignedLong.fromLongBits(v).bigIntegerValue()))
          }
          checkAnswer(df, originalExpected ++ boundaryExpected)
        }
      }
    }
  }

  test("SPARK-35640: read binary as timestamp should throw schema incompatible error") {
    val data = (1 to 4).map(i => Tuple1(i.toString))
    val readSchema = StructType(Seq(StructField("_1", DataTypes.TimestampType)))

    withParquetFile(data) { path =>
      checkErrorMatchPVals(
        exception = intercept[SparkException] {
          spark.read.schema(readSchema).parquet(path).collect()
        },
        condition = "FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH",
        parameters = Map(
          "path" -> ".*",
          "column" -> "\\[_1\\]",
          "expectedType" -> "timestamp",
          "actualType" -> "BINARY"
        )
      )
    }
  }

  test("write metadata") {
    val hadoopConf = spark.sessionState.newHadoopConf()
    withTempPath { file =>
      val path = new Path(file.toURI.toString)
      val fs = FileSystem.getLocal(hadoopConf)
      val schema = schemaFor[(Int, String)]
      writeMetadata(schema, path, hadoopConf)

      assert(fs.exists(new Path(path, ParquetFileWriter.PARQUET_COMMON_METADATA_FILE)))
      assert(fs.exists(new Path(path, ParquetFileWriter.PARQUET_METADATA_FILE)))

      val expectedSchema = new SparkToParquetSchemaConverter().convert(schema)
      val actualSchema = readFooter(path, hadoopConf).getFileMetaData.getSchema

      actualSchema.checkContains(expectedSchema)
      expectedSchema.checkContains(actualSchema)
    }
  }

  test("save - overwrite") {
    withParquetFile((1 to 10).map(i => (i, i.toString))) { file =>
      val newData = (11 to 20).map(i => (i, i.toString))
      newData.toDF().write.format("parquet").mode(SaveMode.Overwrite).save(file)
      readParquetFile(file) { df =>
        checkAnswer(df, newData.map(Row.fromTuple))
      }
    }
  }

  test("save - ignore") {
    val data = (1 to 10).map(i => (i, i.toString))
    withParquetFile(data) { file =>
      val newData = (11 to 20).map(i => (i, i.toString))
      newData.toDF().write.format("parquet").mode(SaveMode.Ignore).save(file)
      readParquetFile(file) { df =>
        checkAnswer(df, data.map(Row.fromTuple))
      }
    }
  }

  test("save - throw") {
    val data = (1 to 10).map(i => (i, i.toString))
    withParquetFile(data) { file =>
      val newData = (11 to 20).map(i => (i, i.toString))
      val errorMessage = intercept[Throwable] {
        newData.toDF().write.format("parquet").mode(SaveMode.ErrorIfExists).save(file)
      }.getMessage
      assert(errorMessage.contains("already exists"))
    }
  }

  test("save - append") {
    val data = (1 to 10).map(i => (i, i.toString))
    withParquetFile(data) { file =>
      val newData = (11 to 20).map(i => (i, i.toString))
      newData.toDF().write.format("parquet").mode(SaveMode.Append).save(file)
      readParquetFile(file) { df =>
        checkAnswer(df, (data ++ newData).map(Row.fromTuple))
      }
    }
  }

  test("SPARK-6315 regression test") {
    // Spark 1.1 and prior versions write Spark schema as case class string into Parquet metadata.
    // This has been deprecated by JSON format since 1.2.  Notice that, 1.3 further refactored data
    // types API, and made StructType.fields an array.  This makes the result of StructType.toString
    // different from prior versions: there's no "Seq" wrapping the fields part in the string now.
    val sparkSchema =
      "StructType(Seq(StructField(a,BooleanType,false),StructField(b,IntegerType,false)))"

    // The Parquet schema is intentionally made different from the Spark schema.  Because the new
    // Parquet data source simply falls back to the Parquet schema once it fails to parse the Spark
    // schema.  By making these two different, we are able to assert the old style case class string
    // is parsed successfully.
    val parquetSchema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int32 c;
        |}
      """.stripMargin)

    withTempPath { location =>
      val extraMetadata = Map(ParquetReadSupport.SPARK_METADATA_KEY -> sparkSchema.toString)
      val path = new Path(location.getCanonicalPath)
      val conf = spark.sessionState.newHadoopConf()
      writeMetadata(parquetSchema, path, conf, extraMetadata)

      readParquetFile(path.toString) { df =>
        assertResult(df.schema) {
          StructType(
            StructField("a", BooleanType, nullable = true) ::
              StructField("b", IntegerType, nullable = true) ::
              Nil)
        }
      }
    }
  }

  test("SPARK-8121: spark.sql.parquet.output.committer.class shouldn't be overridden") {
    withSQLConf(SQLConf.FILE_COMMIT_PROTOCOL_CLASS.key ->
        classOf[SQLHadoopMapReduceCommitProtocol].getCanonicalName) {
      val extraOptions = Map(
        SQLConf.OUTPUT_COMMITTER_CLASS.key -> classOf[ParquetOutputCommitter].getCanonicalName,
        SQLConf.PARQUET_OUTPUT_COMMITTER_CLASS.key ->
          classOf[JobCommitFailureParquetOutputCommitter].getCanonicalName
      )
      withTempPath { dir =>
        val message = intercept[RuntimeException] {
          spark.range(0, 1).write.options(extraOptions).parquet(dir.getCanonicalPath)
        }.getMessage
        assert(message === "Intentional exception for testing purposes")
      }
    }
  }

  test("SPARK-6330 regression test") {
    // In 1.3.0, save to fs other than file: without configuring core-site.xml would get:
    // IllegalArgumentException: Wrong FS: hdfs://..., expected: file:///
    intercept[Throwable] {
      spark.read.parquet("file:///nonexistent")
    }
    val errorMessage = intercept[Throwable] {
      spark.read.parquet("hdfs://nonexistent")
    }.toString
    assert(errorMessage.contains("UnknownHostException") ||
        errorMessage.contains("is not a valid DFS filename"))
  }

  test("SPARK-7837 Do not close output writer twice when commitTask() fails") {
    withSQLConf(SQLConf.FILE_COMMIT_PROTOCOL_CLASS.key ->
      classOf[SQLHadoopMapReduceCommitProtocol].getCanonicalName) {
      // Using a output committer that always fail when committing a task, so that both
      // `commitTask()` and `abortTask()` are invoked.
      val extraOptions = Map[String, String](
        SQLConf.PARQUET_OUTPUT_COMMITTER_CLASS.key ->
          classOf[TaskCommitFailureParquetOutputCommitter].getCanonicalName
      )

      // Before fixing SPARK-7837, the following code results in an NPE because both
      // `commitTask()` and `abortTask()` try to close output writers.

      withTempPath { dir =>
        val m1 = intercept[SparkException] {
          spark.range(1).coalesce(1).write.options(extraOptions).parquet(dir.getCanonicalPath)
        }
        assert(m1.getCondition == "TASK_WRITE_FAILED")
        assert(m1.getCause.getMessage.contains("Intentional exception for testing purposes"))
      }

      withTempPath { dir =>
        val m2 = intercept[SparkException] {
          val df = spark.range(1).select($"id" as Symbol("a"), $"id" as Symbol("b"))
            .coalesce(1)
          df.write.partitionBy("a").options(extraOptions).parquet(dir.getCanonicalPath)
        }
        if (m2.getCondition != null) {
          assert(m2.getCondition == "TASK_WRITE_FAILED")
          assert(m2.getCause.getMessage.contains("Intentional exception for testing purposes"))
        } else {
          assert(m2.getMessage.contains("TASK_WRITE_FAILED"))
        }
      }
    }
  }

  test("SPARK-11044 Parquet writer version fixed as version1 ") {
    withSQLConf(SQLConf.FILE_COMMIT_PROTOCOL_CLASS.key ->
        classOf[SQLHadoopMapReduceCommitProtocol].getCanonicalName) {
      // For dictionary encoding, Parquet changes the encoding types according to its writer
      // version. So, this test checks one of the encoding types in order to ensure that
      // the file is written with writer version2.
      val extraOptions = Map[String, String](
        // Write a Parquet file with writer version2.
        ParquetOutputFormat.WRITER_VERSION -> ParquetProperties.WriterVersion.PARQUET_2_0.toString,
        // By default, dictionary encoding is enabled from Parquet 1.2.0 but
        // it is enabled just in case.
        ParquetOutputFormat.ENABLE_DICTIONARY -> "true"
      )

      val hadoopConf = spark.sessionState.newHadoopConfWithOptions(extraOptions)

      withSQLConf(ParquetOutputFormat.JOB_SUMMARY_LEVEL -> "ALL") {
        withTempPath { dir =>
          val path = s"${dir.getCanonicalPath}/part-r-0.parquet"
          spark.range(1 << 16).selectExpr("(id % 4) AS i")
            .coalesce(1).write.options(extraOptions).mode("overwrite").parquet(path)

          val blockMetadata = readFooter(new Path(path), hadoopConf).getBlocks.asScala.head
          val columnChunkMetadata = blockMetadata.getColumns.asScala.head

          // If the file is written with version2, this should include
          // Encoding.RLE_DICTIONARY type. For version1, it is Encoding.PLAIN_DICTIONARY
          assert(columnChunkMetadata.getEncodings.contains(Encoding.RLE_DICTIONARY))
        }
      }
    }
  }

  test("null and non-null strings") {
    // Create a dataset where the first values are NULL and then some non-null values. The
    // number of non-nulls needs to be bigger than the ParquetReader batch size.
    val data: Dataset[String] = spark.range(200).map (i =>
      if (i < 150) null
      else "a"
    )
    val df = data.toDF("col")
    assert(df.agg("col" -> "count").collect().head.getLong(0) == 50)

    withTempPath { dir =>
      val path = s"${dir.getCanonicalPath}/data"
      df.write.parquet(path)

      readParquetFile(path) { df2 =>
        assert(df2.agg("col" -> "count").collect().head.getLong(0) == 50)
      }
    }
  }

  test("read dictionary encoded decimals written as INT32") {
    withAllParquetReaders {
      checkAnswer(
        // Decimal column in this file is encoded using plain dictionary
        readResourceParquetFile("test-data/dec-in-i32.parquet"),
        spark.range(1 << 4).select($"id" % 10 cast DecimalType(5, 2) as Symbol("i32_dec")))
    }
  }

  test("explode nested lists crossing a rowgroup boundary") {
    withAllParquetReaders {
      checkAnswer(
        readResourceParquetFile("test-data/packed-list-vectorized.parquet")
          .selectExpr("explode(DIStatus.command_status.actions_status)")
          .selectExpr("col.result"),
        List.fill(4992)(Row("SUCCESS")))
    }
  }

  test("read dictionary encoded decimals written as INT64") {
    withAllParquetReaders {
      checkAnswer(
        // Decimal column in this file is encoded using plain dictionary
        readResourceParquetFile("test-data/dec-in-i64.parquet"),
        spark.range(1 << 4).select($"id" % 10 cast DecimalType(10, 2) as Symbol("i64_dec")))
    }
  }

  test("read dictionary encoded decimals written as FIXED_LEN_BYTE_ARRAY") {
    withAllParquetReaders {
      checkAnswer(
        // Decimal column in this file is encoded using plain dictionary
        readResourceParquetFile("test-data/dec-in-fixed-len.parquet"),
        spark.range(1 << 4)
          .select($"id" % 10 cast DecimalType(10, 2) as Symbol("fixed_len_dec")))
    }
  }

  test("read dictionary and plain encoded timestamp_millis written as INT64") {
    withAllParquetReaders {
      checkAnswer(
        // timestamp column in this file is encoded using combination of plain
        // and dictionary encodings.
        readResourceParquetFile("test-data/timemillis-in-i64.parquet"),
        (1 to 3).map(i => Row(new java.sql.Timestamp(10))))
    }
  }

  test("SPARK-40128 read DELTA_LENGTH_BYTE_ARRAY encoded strings") {
    withAllParquetReaders {
      checkAnswer(
        // "fruit" column in this file is encoded using DELTA_LENGTH_BYTE_ARRAY.
        // The file comes from https://github.com/apache/parquet-testing
        readResourceParquetFile("test-data/delta_length_byte_array.parquet"),
        (0 to 999).map(i => Row("apple_banana_mango" + Integer.toString(i * i))))
    }
  }

  test("SPARK-12589 copy() on rows returned from reader works for strings") {
    withTempPath { dir =>
      val data = (1, "abc") ::(2, "helloabcde") :: Nil
      data.toDF().write.parquet(dir.getCanonicalPath)
      var hash1: Int = 0
      var hash2: Int = 0
      (false :: true :: Nil).foreach { v =>
        withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> v.toString) {
          val df = spark.read.parquet(dir.getCanonicalPath)
          val rows = df.queryExecution.toRdd.map(_.copy()).collect()
          val unsafeRows = rows.map(_.asInstanceOf[UnsafeRow])
          if (!v) {
            hash1 = unsafeRows(0).hashCode()
            hash2 = unsafeRows(1).hashCode()
          } else {
            assert(hash1 == unsafeRows(0).hashCode())
            assert(hash2 == unsafeRows(1).hashCode())
          }
        }
      }
    }
  }

  test("SPARK-36726: test incorrect Parquet row group file offset") {
    readParquetFile(testFile("test-data/malformed-file-offset.parquet")) { df =>
      assert(df.count() == 3650)
    }
  }

  test("VectorizedParquetRecordReader - direct path read") {
    val data = (0 to 10).map(i => (i, (i + 'a').toChar.toString))
    withTempPath { dir =>
      spark.createDataFrame(data).repartition(1).write.parquet(dir.getCanonicalPath)
      val file = TestUtils.listDirectory(dir).head;
      {
        val conf = spark.sessionState.conf
        val reader = new VectorizedParquetRecordReader(
          conf.offHeapColumnVectorEnabled, conf.parquetVectorizedReaderBatchSize)
        try {
          reader.initialize(file, null)
          val result = mutable.ArrayBuffer.empty[(Int, String)]
          while (reader.nextKeyValue()) {
            val row = reader.getCurrentValue.asInstanceOf[InternalRow]
            val v = (row.getInt(0), row.getString(1))
            result += v
          }
          assert(data.toSet == result.toSet)
        } finally {
          reader.close()
        }
      }

      // Project just one column
      {
        val conf = spark.sessionState.conf
        val reader = new VectorizedParquetRecordReader(
          conf.offHeapColumnVectorEnabled, conf.parquetVectorizedReaderBatchSize)
        try {
          reader.initialize(file, ("_2" :: Nil).asJava)
          val result = mutable.ArrayBuffer.empty[(String)]
          while (reader.nextKeyValue()) {
            val row = reader.getCurrentValue.asInstanceOf[InternalRow]
            result += row.getString(0)
          }
          assert(data.map(_._2).toSet == result.toSet)
        } finally {
          reader.close()
        }
      }

      // Project columns in opposite order
      {
        val conf = spark.sessionState.conf
        val reader = new VectorizedParquetRecordReader(
          conf.offHeapColumnVectorEnabled, conf.parquetVectorizedReaderBatchSize)
        try {
          reader.initialize(file, ("_2" :: "_1" :: Nil).asJava)
          val result = mutable.ArrayBuffer.empty[(String, Int)]
          while (reader.nextKeyValue()) {
            val row = reader.getCurrentValue.asInstanceOf[InternalRow]
            val v = (row.getString(0), row.getInt(1))
            result += v
          }
          assert(data.map { x => (x._2, x._1) }.toSet == result.toSet)
        } finally {
          reader.close()
        }
      }

      // Empty projection
      {
        val conf = spark.sessionState.conf
        val reader = new VectorizedParquetRecordReader(
          conf.offHeapColumnVectorEnabled, conf.parquetVectorizedReaderBatchSize)
        try {
          reader.initialize(file, List[String]().asJava)
          var result = 0
          while (reader.nextKeyValue()) {
            result += 1
          }
          assert(result == data.length)
        } finally {
          reader.close()
        }
      }
    }
  }

  test("VectorizedParquetRecordReader - partition column types") {
    withTempPath { dir =>
      Seq(1).toDF().repartition(1).write.parquet(dir.getCanonicalPath)

      val dataTypes =
        Seq(StringType, BooleanType, ByteType, BinaryType, ShortType, IntegerType, LongType,
          FloatType, DoubleType, DecimalType(25, 5), DateType, TimestampType)

      val constantValues =
        Seq(
          UTF8String.fromString("a string"),
          true,
          1.toByte,
          "Spark SQL".getBytes,
          2.toShort,
          3,
          Long.MaxValue,
          0.25.toFloat,
          0.75D,
          Decimal("1234.23456"),
          DateTimeUtils.fromJavaDate(java.sql.Date.valueOf("2015-01-01")),
          DateTimeUtils.fromJavaTimestamp(java.sql.Timestamp.valueOf("2015-01-01 23:50:59.123")))

      dataTypes.zip(constantValues).foreach { case (dt, v) =>
        val schema = StructType(StructField("pcol", dt) :: Nil)
        val conf = spark.sessionState.conf
        val vectorizedReader = new VectorizedParquetRecordReader(
          conf.offHeapColumnVectorEnabled, conf.parquetVectorizedReaderBatchSize)
        val partitionValues = new GenericInternalRow(Array(v))
        val file = TestUtils.listDirectory(dir).head

        try {
          vectorizedReader.initialize(file, null)
          vectorizedReader.initBatch(schema, partitionValues)
          vectorizedReader.nextKeyValue()
          val row = vectorizedReader.getCurrentValue.asInstanceOf[InternalRow]

          // Use `GenericMutableRow` by explicitly copying rather than `ColumnarBatch`
          // in order to use get(...) method which is not implemented in `ColumnarBatch`.
          val actual = row.copy().get(1, dt)
          val expected = v
          if (dt.isInstanceOf[BinaryType]) {
            assert(actual.asInstanceOf[Array[Byte]] sameElements expected.asInstanceOf[Array[Byte]])
          } else {
            assert(actual == expected)
          }
        } finally {
          vectorizedReader.close()
        }
      }
    }
  }

  test("SPARK-18433: Improve DataSource option keys to be more case-insensitive") {
    withSQLConf(
      SQLConf.PARQUET_COMPRESSION.key -> ParquetCompressionCodec.SNAPPY.lowerCaseName()) {
      val option = new ParquetOptions(
        Map("Compression" -> ParquetCompressionCodec.UNCOMPRESSED.lowerCaseName()),
        spark.sessionState.conf)
      assert(option.compressionCodecClassName == ParquetCompressionCodec.UNCOMPRESSED.name)
    }
  }

  test("SPARK-40667: validate Parquet Options") {
    assert(ParquetOptions.getAllOptions.size == 5)
    // Please add validation on any new parquet options here
    assert(ParquetOptions.isValidOption("mergeSchema"))
    assert(ParquetOptions.isValidOption("compression"))
    assert(ParquetOptions.isValidOption("parquet.compression"))
    assert(ParquetOptions.isValidOption("datetimeRebaseMode"))
    assert(ParquetOptions.isValidOption("int96RebaseMode"))
  }

  test("SPARK-23173 Writing a file with data converted from JSON with and incorrect user schema") {
    withTempPath { file =>
      val jsonData =
        """{
        |  "a": 1,
        |  "c": "foo"
        |}
        |""".stripMargin
      val jsonSchema = new StructType()
        .add("a", LongType, nullable = false)
        .add("b", StringType, nullable = false)
        .add("c", StringType, nullable = false)
      spark.range(1).select(from_json(lit(jsonData), jsonSchema) as "input")
        .write.parquet(file.getAbsolutePath)
      checkAnswer(spark.read.parquet(file.getAbsolutePath), Seq(Row(Row(1, null, "foo"))))
    }
  }

  test("SPARK-62912: Fail to write a NULL value to a non-nullable field") {
    Seq(false, true).foreach { legacyFormat =>
      Seq(
        (StructField("v", IntegerType, nullable = false), null, "\nv\n"),
        (StructField("v", new StructType().add("x", IntegerType, nullable = false)),
          InternalRow(null), "\nv\nx\n"),
        (StructField("v", SqlObjectType(Array(StructField("x", IntegerType, nullable = false)))),
          InternalRow(null), "\nv\nx\n"),
        (StructField("v", ArrayType(IntegerType, containsNull = false)),
          new GenericArrayData(Array[Any](null)), "\nv\nelement\n"),
        (StructField("v", MapType(IntegerType, IntegerType, valueContainsNull = false)),
          ArrayBasedMapData(Array[Any](1), Array[Any](null)), "\nv\nvalue\n")
      ).foreach { case (field, value, walkedTypePath) =>
        val conf = parquetWriterConf(new StructType(Array(field)))
        conf.set(SQLConf.PARQUET_WRITE_LEGACY_FORMAT.key, legacyFormat.toString)
        val support = new ParquetWriteSupport
        support.init(conf)
        // The write fails within the record, so it needs no real Parquet output.
        support.prepareForWrite(mock(classOf[RecordConsumer]))
        checkError(
          exception = intercept[SparkRuntimeException](support.write(InternalRow(value))),
          condition = "NOT_NULL_ASSERT_VIOLATION",
          parameters = Map("walkedTypePath" -> walkedTypePath))
      }
    }
  }

  test("Write Spark version into Parquet metadata") {
    withTempPath { dir =>
      spark.range(1).repartition(1).write.parquet(dir.getAbsolutePath)
      assert(getMetaData(dir)(SPARK_VERSION_METADATA_KEY) === SPARK_VERSION_SHORT)
    }
  }

  Seq(true, false).foreach { vec =>
    test(s"SPARK-34167: read LongDecimals with precision < 10, VectorizedReader $vec") {
      // decimal32-written-as-64-bit.snappy.parquet was generated using a 3rd-party library. It has
      // 10 rows of Decimal(9, 1) written as LongDecimal instead of an IntDecimal
      readParquetFile(testFile("test-data/decimal32-written-as-64-bit.snappy.parquet"), vec) {
        df =>
          assert(10 == df.collect().length)
          val first10Df = df.head(10)
          assert(
            Seq(792059492, 986842987, 540247998, null, 357991078,
              494131059, 92536396, 426847157, -999999999, 204486094)
              .zip(first10Df).forall(d =>
              d._2.isNullAt(0) && d._1 == null ||
                d._1 == d._2.getDecimal(0).unscaledValue().intValue()
            ))
      }
      // decimal32-written-as-64-bit-dict.snappy.parquet was generated using a 3rd-party library. It
      // has 2048 rows of Decimal(3, 1) written as LongDecimal instead of an IntDecimal
      readParquetFile(
        testFile("test-data/decimal32-written-as-64-bit-dict.snappy.parquet"), vec) {
        df =>
          assert(2048 == df.collect().length)
          val first10Df = df.head(10)
          assert(Seq(751, 937, 511, null, 337, 467, 84, 403, -999, 190)
            .zip(first10Df).forall(d =>
            d._2.isNullAt(0) && d._1 == null ||
              d._1 == d._2.getDecimal(0).unscaledValue().intValue()))

          val last10Df = df.tail(10)
          assert(Seq(866, 20, 492, 76, 824, 604, 343, 820, 864, 243)
            .zip(last10Df).forall(d =>
            d._1 == d._2.getDecimal(0).unscaledValue().intValue()))
      }
    }
  }

  test("SPARK-49991: Respect 'mapreduce.output.basename' to generate file names") {
    withTempPath { dir =>
      withSQLConf("mapreduce.output.basename" -> "apachespark") {
        spark.range(1).coalesce(1).write.parquet(dir.getCanonicalPath)
        val df = spark.read.parquet(dir.getCanonicalPath)
        assert(df.inputFiles.head.contains("apachespark"))
        checkAnswer(spark.read.parquet(dir.getCanonicalPath), Row(0))
      }
    }
  }

  test("Read TimeType for the logical TIME type") {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 time_micros(TIME(MICROS,false));
        |}""".stripMargin)

    for (dictEnabled <- Seq(true, false)) {
      withTempDir { dir =>
        val tablePath = new Path(s"${dir.getCanonicalPath}/times.parquet")
        val numRecords = 100

        val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = dictEnabled)
        (0 until numRecords).foreach { i =>
          val record = new SimpleGroup(schema)
          record.add(0, localTime(23, 59, 59, 123456) / DateTimeConstants.NANOS_PER_MICROS)
          writer.write(record)
        }
        writer.close

        withAllParquetReaders {
          val df = spark.read.parquet(tablePath.toString)
          assertResult(df.schema) { new StructType().add("time_micros", TimeType()) }
          val lt = LocalTime.of(23, 59, 59, 123456000)
          val expected = (0 until numRecords).map { _ => lt }.toDF()
          checkAnswer(df, expected)
        }
      }
    }
  }

  test("SPARK-57416: read INT64 TIME(MICROS, isAdjustedToUTC=true) as TimeType " +
    "on both readers") {
    // The Parquet TIME logical type may carry isAdjustedToUTC=true. Spark's TimeType is
    // zone-less local time, so such a column is decoded as the raw micros-of-day, exactly
    // as isAdjustedToUTC=false. Before SPARK-57416 the Types Framework row-based read guard
    // rejected this encoding (FAILED_READ_FILE) while the vectorized path accepted it,
    // leaving the two readers inconsistent. This pins that both readers now accept it.
    // The column must be supplied via an explicit read schema because schema inference
    // maps isAdjustedToUTC=true to an unsupported type.
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 time_micros(TIME(MICROS,true));
        |}""".stripMargin)
    val readSchema = new StructType().add("time_micros", TimeType())

    for (dictEnabled <- Seq(true, false)) {
      withTempDir { dir =>
        val tablePath = new Path(s"${dir.getCanonicalPath}/times_utc.parquet")
        val numRecords = 100

        val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = dictEnabled)
        (0 until numRecords).foreach { _ =>
          val record = new SimpleGroup(schema)
          record.add(0, localTime(23, 59, 59, 123456) / DateTimeConstants.NANOS_PER_MICROS)
          writer.write(record)
        }
        writer.close

        withAllParquetReaders {
          val df = spark.read.schema(readSchema).parquet(tablePath.toString)
          assertResult(df.schema)(readSchema)
          val lt = LocalTime.of(23, 59, 59, 123456000)
          val expected = (0 until numRecords).map { _ => lt }.toDF()
          checkAnswer(df, expected)
        }
        withSQLConf(SQLConf.PARQUET_TIME_TYPE_ALLOW_IS_ADJUSTED_TO_UTC_READ.key -> "true") {
          withAllParquetReaders {
            val df = spark.read.parquet(tablePath.toString)
            assertResult(df.schema) { new StructType().add("time_micros", TimeType()) }
            val lt = LocalTime.of(23, 59, 59, 123456000)
            val expected = (0 until numRecords).map { _ => lt }.toDF()
            checkAnswer(df, expected)
          }
        }
      }
    }
  }

  test("Read TimeType for the logical TIME(NANOS) type") {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 time_nanos(TIME(NANOS,false));
        |}""".stripMargin)

    for (dictEnabled <- Seq(true, false)) {
      withTempDir { dir =>
        val tablePath = new Path(s"${dir.getCanonicalPath}/times.parquet")
        val numRecords = 100

        val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = dictEnabled)
        (0 until numRecords).foreach { _ =>
          val record = new SimpleGroup(schema)
          // Internal storage is nanoseconds since midnight; TIME(NANOS) writes it unchanged.
          record.add(0, localTime(23, 59, 59, 123456, 789))
          writer.write(record)
        }
        writer.close

        withAllParquetReaders {
          val df = spark.read.parquet(tablePath.toString)
          assertResult(df.schema) {
            new StructType().add("time_nanos", TimeType(TimeType.NANOS_PRECISION))
          }
          val lt = LocalTime.of(23, 59, 59, 123456789)
          val expected = (0 until numRecords).map { _ => lt }.toDF()
          checkAnswer(df, expected)
        }
      }
    }
  }

  test("TimeType nanosecond round-trip through Parquet") {
    withAllParquetReaders {
      Seq(7, 8, 9).foreach { p =>
        withTempPath { path =>
          val df = spark.sql(
            s"SELECT CAST(TIME '23:59:59.123456789' AS TIME($p)) AS t")
          df.write.parquet(path.getCanonicalPath)
          val readBack = spark.read.parquet(path.getCanonicalPath)
          assert(readBack.schema.head.dataType === TimeType(p))
          checkAnswer(readBack, df)
        }
      }
    }
  }

  test("Read TIME with a lower precision than the stored value truncates in both readers") {
    // A raw TIME(NANOS) file carrying full nanosecond precision (.123456789), read back with an
    // explicit lower precision (TIME(7)). Both the vectorized and the row-based reader must drop
    // the sub-100ns digits (.123456789 -> .1234567); otherwise the requested type's precision is
    // violated. Covers both the dictionary and plain decode paths.
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 time_nanos(TIME(NANOS,false));
        |}""".stripMargin)
    val readSchema = new StructType().add("time_nanos", TimeType(7))
    val expected = LocalTime.of(23, 59, 59, 123456700)

    for (dictEnabled <- Seq(true, false)) {
      withTempDir { dir =>
        val tablePath = new Path(s"${dir.getCanonicalPath}/times.parquet")
        val numRecords = 100

        val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = dictEnabled)
        (0 until numRecords).foreach { _ =>
          val record = new SimpleGroup(schema)
          record.add(0, localTime(23, 59, 59, 123456, 789))
          writer.write(record)
        }
        writer.close

        withAllParquetReaders {
          val df = spark.read.schema(readSchema).parquet(tablePath.toString)
          assertResult(df.schema)(readSchema)
          checkAnswer(df, (0 until numRecords).map(_ => Row(expected)))
        }
      }
    }
  }

  test("SPARK-55444: vectorized read rejects an incompatible encoding requested as TimeType") {
    // TimeTypeParquetOps.getVectorUpdater returns None for any encoding other than INT64
    // TIME(MICROS/NANOS), so the vectorized factory falls through to a clean
    // SchemaColumnConvertNotSupportedException (surfaced as FAILED_READ_FILE) instead of
    // silently mis-decoding - e.g. running readLongs over an INT32 column. This is the
    // end-to-end counterpart of the unit-level reject assertions in TimeTypeParquetOpsSuite,
    // pinned on the actual vectorized reader (the path the descriptor guard protects).
    val readSchema = new StructType().add("c", TimeType())
    // (Parquet column definition, writer of one matching-primitive value for that column)
    val cases: Seq[(String, SimpleGroup => Unit)] = Seq(
      ("required int32 c(TIME(MILLIS,false));", _.add(0, 0)),     // wrong primitive
      ("required int64 c;", _.add(0, 0L)),                        // no TIME annotation
      ("required int64 c(TIMESTAMP(MICROS,false));", _.add(0, 0L)) // wrong annotation
    )
    for ((column, addValue) <- cases) {
      val schema = MessageTypeParser.parseMessageType(s"message root {\n  $column\n}")
      withTempDir { dir =>
        val tablePath = new Path(s"${dir.getCanonicalPath}/incompatible.parquet")
        val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = false)
        (0 until 10).foreach { _ =>
          val record = new SimpleGroup(schema)
          addValue(record)
          writer.write(record)
        }
        writer.close

        withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true") {
          val e = intercept[SparkException] {
            spark.read.schema(readSchema).parquet(tablePath.toString).collect()
          }
          assert(e.getCondition === "FAILED_READ_FILE.PARQUET_COLUMN_DATA_TYPE_MISMATCH",
            s"[$column] expected a clean column-type-mismatch, got ${e.getCondition}")
        }
      }
    }
  }

  test("SPARK-55444: vectorized read of a nullable TIME(NANOS) column (single-value path)") {
    // A nullable (OPTIONAL) column interleaves def-levels, splitting value runs into sub-batch
    // lengths that drive VectorizedRleValuesReader down the runLen == 1 path - i.e.
    // TimeVectorUpdater.readValue / decodeSingleDictionaryId. The existing REQUIRED TIME tests
    // only exercise the bulk readValues path, so this closes the single-value decode gap (and,
    // via withAllParquetReaders, cross-checks the row-based reader on nulls).
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional int64 time_nanos(TIME(NANOS,false));
        |}""".stripMargin)
    val readSchema = new StructType().add("time_nanos", TimeType(TimeType.NANOS_PRECISION))
    val lt = LocalTime.of(23, 59, 59, 123456789)

    for (dictEnabled <- Seq(true, false)) {
      withTempDir { dir =>
        val tablePath = new Path(s"${dir.getCanonicalPath}/times_nullable.parquet")
        val numRecords = 100
        val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = dictEnabled)
        (0 until numRecords).foreach { i =>
          val record = new SimpleGroup(schema)
          // Every 7th row is null (the field is simply omitted): interleaves null/value runs.
          if (i % 7 != 0) record.add(0, localTime(23, 59, 59, 123456, 789))
          writer.write(record)
        }
        writer.close

        withAllParquetReaders {
          val df = spark.read.schema(readSchema).parquet(tablePath.toString)
          assertResult(df.schema)(readSchema)
          val expected = (0 until numRecords).map { i => if (i % 7 == 0) Row(null) else Row(lt) }
          checkAnswer(df, expected)
        }
      }
    }
  }

  test("Read TimeType for the logical TIME type with isAdjustedToUTC=true throws by default") {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 time_micros(TIME(MICROS,true));
        |}""".stripMargin)

    withTempDir { dir =>
      val tablePath = new Path(s"${dir.getCanonicalPath}/times.parquet")
      val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = false)
      val record = new SimpleGroup(schema)
      record.add(0, localTime(12, 0, 0, 0) / DateTimeConstants.NANOS_PER_MICROS)
      writer.write(record)
      writer.close

      checkError(
        exception = intercept[org.apache.spark.sql.AnalysisException] {
          spark.read.parquet(tablePath.toString).collect()
        },
        condition = "PARQUET_TYPE_ILLEGAL",
        parameters = Map("parquetType" -> "INT64 (TIME(MICROS,true))")
      )
    }
  }

  test("SPARK-53368: infer TIME(NANOS, isAdjustedToUTC=true) as TimeType only with the config on") {
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 time_nanos(TIME(NANOS,true));
        |}""".stripMargin)

    withTempDir { dir =>
      val tablePath = new Path(s"${dir.getCanonicalPath}/times_nanos_utc.parquet")
      val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = false)
      val record = new SimpleGroup(schema)
      // Internal storage is nanoseconds since midnight; TIME(NANOS) writes it unchanged.
      record.add(0, localTime(23, 59, 59, 123456, 789))
      writer.write(record)
      writer.close

      // By default, schema inference rejects isAdjustedToUTC=true.
      checkError(
        exception = intercept[org.apache.spark.sql.AnalysisException] {
          spark.read.parquet(tablePath.toString).collect()
        },
        condition = "PARQUET_TYPE_ILLEGAL",
        parameters = Map("parquetType" -> "INT64 (TIME(NANOS,true))")
      )

      // With the config on, it infers as TimeType(NANOS) and decodes the raw nanos-of-day.
      withSQLConf(SQLConf.PARQUET_TIME_TYPE_ALLOW_IS_ADJUSTED_TO_UTC_READ.key -> "true") {
        withAllParquetReaders {
          val df = spark.read.parquet(tablePath.toString)
          assertResult(df.schema) {
            new StructType().add("time_nanos", TimeType(TimeType.NANOS_PRECISION))
          }
          checkAnswer(df, Row(LocalTime.of(23, 59, 59, 123456789)))
        }
      }
    }
  }

  // Deterministic INT32 sample shared by the INT32 widening tests below. Mixes sign,
  // zero, and MIN/MAX boundaries to catch sign-extension and precision regressions.
  private def widenSampleAt(i: Int): Int = i % 5 match {
    case 0 => Int.MinValue + i
    case 1 => -1
    case 2 => 0
    case 3 => Int.MaxValue - i
    case _ => i * 13 - 7
  }

  test("INT32 -> Long widening end-to-end via vectorized read path") {
    // Round-trips an INT32 Parquet file read back with a Long schema, exercising
    // IntegerToLongUpdater on the vectorized path. Covers a non-null column (REQUIRED,
    // no def-levels) and a nullable column (OPTIONAL, def-levels split runs and force
    // `readValue` calls alongside `readValues`). `withAllParquetReaders` also exercises
    // the row-based (parquet-mr) reader, which provides additional correctness coverage.
    withTempPath { file =>
      val n = 5000
      val nonNullData = (0 until n).map(i => Row(widenSampleAt(i)))
      // Every 7th row is null: splits the run pattern enough to force the PACKED def-level
      // path to interleave value runs with null runs at sub-batch lengths.
      val nullableData = (0 until n).map { i =>
        if (i % 7 == 0) Row(null) else Row(widenSampleAt(i))
      }

      val nonNullWriteSchema = new StructType().add("v", IntegerType, nullable = false)
      val nonNullReadSchema = new StructType().add("v", LongType, nullable = false)
      val nullableWriteSchema = new StructType().add("v", IntegerType, nullable = true)
      val nullableReadSchema = new StructType().add("v", LongType, nullable = true)

      val nonNullPath = new java.io.File(file, "nonnull").getCanonicalPath
      val nullablePath = new java.io.File(file, "nullable").getCanonicalPath
      spark.createDataFrame(spark.sparkContext.parallelize(nonNullData, 4), nonNullWriteSchema)
        .write.parquet(nonNullPath)
      spark.createDataFrame(spark.sparkContext.parallelize(nullableData, 4), nullableWriteSchema)
        .write.parquet(nullablePath)

      val expectedNonNull = nonNullData.map(r => Row(r.getInt(0).toLong))
      val expectedNullable = nullableData.map { r =>
        if (r.isNullAt(0)) Row(null) else Row(r.getInt(0).toLong)
      }

      withAllParquetReaders {
        checkAnswer(spark.read.schema(nonNullReadSchema).parquet(nonNullPath), expectedNonNull)
        checkAnswer(spark.read.schema(nullableReadSchema).parquet(nullablePath), expectedNullable)
      }
    }
  }

  test("INT32 -> Double widening end-to-end via vectorized read path") {
    // Round-trips an INT32 Parquet file read back with a Double schema, exercising
    // IntegerToDoubleUpdater. Same REQUIRED/OPTIONAL coverage as the INT32 -> Long
    // sibling test above; every INT32 fits losslessly in a double, so exact equality
    // is the right assertion.
    withTempPath { file =>
      val n = 5000
      val nonNullData = (0 until n).map(i => Row(widenSampleAt(i)))
      val nullableData = (0 until n).map { i =>
        if (i % 7 == 0) Row(null) else Row(widenSampleAt(i))
      }

      val nonNullWriteSchema = new StructType().add("v", IntegerType, nullable = false)
      val nonNullReadSchema = new StructType().add("v", DoubleType, nullable = false)
      val nullableWriteSchema = new StructType().add("v", IntegerType, nullable = true)
      val nullableReadSchema = new StructType().add("v", DoubleType, nullable = true)

      val nonNullPath = new java.io.File(file, "nonnull").getCanonicalPath
      val nullablePath = new java.io.File(file, "nullable").getCanonicalPath
      spark.createDataFrame(spark.sparkContext.parallelize(nonNullData, 4), nonNullWriteSchema)
        .write.parquet(nonNullPath)
      spark.createDataFrame(spark.sparkContext.parallelize(nullableData, 4), nullableWriteSchema)
        .write.parquet(nullablePath)

      val expectedNonNull = nonNullData.map(r => Row(r.getInt(0).toDouble))
      val expectedNullable = nullableData.map { r =>
        if (r.isNullAt(0)) Row(null) else Row(r.getInt(0).toDouble)
      }

      withAllParquetReaders {
        checkAnswer(spark.read.schema(nonNullReadSchema).parquet(nonNullPath), expectedNonNull)
        checkAnswer(spark.read.schema(nullableReadSchema).parquet(nullablePath), expectedNullable)
      }
    }
  }

  test("FLOAT -> Double widening end-to-end via vectorized read path") {
    // Round-trips a FLOAT Parquet file read back as DoubleType, exercising
    // FloatToDoubleUpdater. Same REQUIRED/OPTIONAL coverage as the INT32 -> Long
    // sibling test above. The widening is Java's primitive float-to-double conversion;
    // `checkAnswer`'s Double comparison treats any NaN as equal to any NaN, so NaN
    // payload preservation is not asserted at this level.
    withTempPath { file =>
      val n = 5000
      def sampleAt(i: Int): Float = i % 7 match {
        case 0 => Float.MinValue
        case 1 => -1.5f
        case 2 => -0.0f
        case 3 => 0.0f
        case 4 => Float.MaxValue
        case 5 => Float.NaN
        case _ => i * 0.125f - 3.25f
      }

      val nonNullData = (0 until n).map(i => Row(sampleAt(i)))
      // Every 11th row is null. Mixed with NaN entries above, this exercises the PACKED
      // def-level path interleaving runs of values with runs of nulls.
      val nullableData = (0 until n).map { i =>
        if (i % 11 == 0) Row(null) else Row(sampleAt(i))
      }

      val nonNullWriteSchema = new StructType().add("v", FloatType, nullable = false)
      val nonNullReadSchema = new StructType().add("v", DoubleType, nullable = false)
      val nullableWriteSchema = new StructType().add("v", FloatType, nullable = true)
      val nullableReadSchema = new StructType().add("v", DoubleType, nullable = true)

      val nonNullPath = new java.io.File(file, "nonnull").getCanonicalPath
      val nullablePath = new java.io.File(file, "nullable").getCanonicalPath
      spark.createDataFrame(spark.sparkContext.parallelize(nonNullData, 4), nonNullWriteSchema)
        .write.parquet(nonNullPath)
      spark.createDataFrame(spark.sparkContext.parallelize(nullableData, 4), nullableWriteSchema)
        .write.parquet(nullablePath)

      val expectedNonNull = nonNullData.map(r => Row(r.getFloat(0).toDouble))
      val expectedNullable = nullableData.map { r =>
        if (r.isNullAt(0)) Row(null) else Row(r.getFloat(0).toDouble)
      }

      withAllParquetReaders {
        checkAnswer(spark.read.schema(nonNullReadSchema).parquet(nonNullPath), expectedNonNull)
        checkAnswer(spark.read.schema(nullableReadSchema).parquet(nullablePath), expectedNullable)
      }
    }
  }

  test("INT64 DECIMAL -> 32-bit DecimalType narrowing end-to-end via vectorized read path") {
    // Round-trips a custom-built parquet file with INT64 + DECIMAL(9, 2) annotation read
    // back as DecimalType(9, 2). DECIMAL(9, _) values fit in int32, so the factory routes
    // through DowncastLongUpdater (target is 32-bit decimal storage). Spark's own writer
    // produces INT32-backed decimal for precision <= 9, so we use `parquet-mr`'s low-level
    // API to force INT64 storage, mirroring the wire format that other writers (e.g. Hive,
    // Impala) produce.
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 v (DECIMAL(9, 2));
        |}""".stripMargin)

    for (dictEnabled <- Seq(true, false)) {
      withTempDir { dir =>
        val tablePath = new Path(s"${dir.getCanonicalPath}/dec.parquet")
        val numRecords = 5000

        val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = dictEnabled)
        (0 until numRecords).foreach { i =>
          val unscaled = i % 5 match {
            case 0 => -999_999_999L
            case 1 => -1L
            case 2 => 0L
            case 3 => 999_999_999L
            case _ => i.toLong * 13L - 7L
          }
          val record = new SimpleGroup(schema)
          record.add(0, unscaled)
          writer.write(record)
        }
        writer.close

        withAllParquetReaders {
          val readSchema = new StructType().add("v", DecimalType(9, 2), nullable = false)
          val df = spark.read.schema(readSchema).parquet(tablePath.toString)
          val expected = (0 until numRecords).map { i =>
            val unscaled = i % 5 match {
              case 0 => -999_999_999L
              case 1 => -1L
              case 2 => 0L
              case 3 => 999_999_999L
              case _ => i.toLong * 13L - 7L
            }
            Row(java.math.BigDecimal.valueOf(unscaled, 2))
          }
          checkAnswer(df, expected)
        }
      }
    }
  }

  test("DATE -> TimestampNTZ widening end-to-end via vectorized read path") {
    // Round-trips a DATE Parquet file read back as TimestampNTZType, exercising
    // DateToTimestampNTZUpdater on the vectorized path in CORRECTED rebase mode.
    // Sample mixes epoch, recent dates, pre-epoch, far-past and far-future days; each
    // day-count converts to UTC midnight via `DateTimeUtils.daysToMicros`. Both
    // REQUIRED and OPTIONAL columns are covered so that `readValue` and `readValues`
    // are both invoked.
    withSQLConf(
        SQLConf.PARQUET_REBASE_MODE_IN_READ.key -> "CORRECTED",
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "CORRECTED") {
      withTempPath { file =>
        val n = 5000
        def sampleAt(i: Int): java.sql.Date = i % 6 match {
          case 0 => java.sql.Date.valueOf("1970-01-01")
          case 1 => java.sql.Date.valueOf("1900-01-01")
          case 2 => java.sql.Date.valueOf("2023-01-01")
          case 3 => java.sql.Date.valueOf("0001-01-01")
          case 4 => java.sql.Date.valueOf("4707-11-28")
          case _ =>
            // Cover every month (1..12) and a few years to exercise month-boundary
            // behavior, not just months 1..9 the previous string-formatting allowed.
            val year = 2020 + (i % 80)
            val month = 1 + (i % 12)
            java.sql.Date.valueOf(f"$year%04d-$month%02d-15")
        }

        val nonNullData = (0 until n).map(i => Row(sampleAt(i)))
        // Every 7th row is null; mixes value runs and null runs at sub-batch lengths.
        val nullableData = (0 until n).map { i =>
          if (i % 7 == 0) Row(null) else Row(sampleAt(i))
        }

        val nonNullWriteSchema = new StructType().add("v", DateType, nullable = false)
        val nonNullReadSchema = new StructType().add("v", TimestampNTZType, nullable = false)
        val nullableWriteSchema = new StructType().add("v", DateType, nullable = true)
        val nullableReadSchema = new StructType().add("v", TimestampNTZType, nullable = true)

        val nonNullPath = new java.io.File(file, "nonnull").getCanonicalPath
        val nullablePath = new java.io.File(file, "nullable").getCanonicalPath
        spark.createDataFrame(spark.sparkContext.parallelize(nonNullData, 4), nonNullWriteSchema)
          .write.parquet(nonNullPath)
        spark.createDataFrame(
          spark.sparkContext.parallelize(nullableData, 4), nullableWriteSchema)
          .write.parquet(nullablePath)

        def dateToNtz(d: java.sql.Date): java.time.LocalDateTime = {
          val days = d.toLocalDate.toEpochDay.toInt
          val micros = DateTimeUtils.daysToMicros(days, java.time.ZoneOffset.UTC)
          DateTimeUtils.microsToLocalDateTime(micros)
        }
        val expectedNonNull = nonNullData.map(r => Row(dateToNtz(r.getDate(0))))
        val expectedNullable = nullableData.map { r =>
          if (r.isNullAt(0)) Row(null) else Row(dateToNtz(r.getDate(0)))
        }

        withAllParquetReaders {
          checkAnswer(spark.read.schema(nonNullReadSchema).parquet(nonNullPath), expectedNonNull)
          checkAnswer(spark.read.schema(nullableReadSchema).parquet(nullablePath), expectedNullable)
        }
      }
    }
  }

  test("SPARK-56872: INT64 DECIMAL into 32-bit Decimal column with dictionary fallback") {
    // `DowncastLongUpdater.decodeSingleDictionaryId` only runs when the vectorized reader has
    // to eagerly drain buffered dictionary IDs, which happens when parquet-mr writes the
    // column as a mix of dictionary-encoded and PLAIN pages. The mix-cardinality values below
    // (4-value pool + unique-per-row) force that fallback; uniformly low- or high-cardinality
    // data bypasses the path. INT64 DECIMAL(p<=9) is built via parquet-mr's low-level writer
    // because Spark's own writer emits INT32 for that case.
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  required int64 v (DECIMAL(9, 2));
        |}""".stripMargin)
    def unscaledAt(i: Int): Long = i % 5 match {
      case 0 => -999_999_999L
      case 1 => -1L
      case 2 => 0L
      case 3 => 999_999_999L
      case _ => i.toLong * 13L - 7L
    }
    withTempDir { dir =>
      val tablePath = new Path(s"${dir.getCanonicalPath}/dec.parquet")
      val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = true)
      val numRecords = 5000
      (0 until numRecords).foreach { i =>
        val record = new SimpleGroup(schema)
        record.add(0, unscaledAt(i))
        writer.write(record)
      }
      writer.close()

      withAllParquetReaders {
        val readSchema = new StructType().add("v", DecimalType(9, 2), nullable = false)
        val df = spark.read.schema(readSchema).parquet(tablePath.toString)
        val expected = (0 until numRecords).map { i =>
          Row(java.math.BigDecimal.valueOf(unscaledAt(i), 2))
        }
        checkAnswer(df, expected)
      }
    }
  }

  test("SPARK-57828: vectorized read of TIMESTAMP(NANOS) with dictionary encoding") {
    // Exercises TimestampNanosVectorUpdater.decodeSingleDictionaryId by writing a file with
    // dictionary encoding enabled and a nullable column (OPTIONAL repetition, which forces
    // single-value decode paths via def-level interleaving). Analogous to the TIME(NANOS)
    // dictionary test above (SPARK-55444).
    val schema = MessageTypeParser.parseMessageType(
      """message root {
        |  optional int64 ts_nanos(TIMESTAMP(NANOS,true));
        |}""".stripMargin)
    val readSchema = new StructType()
      .add("ts_nanos", TimestampLTZNanosType(TimestampLTZNanosType.NANOS_PRECISION))

    // 1_000_000_500 ns = epoch micros 1000000 + 500 ns within micro
    // Instant: 1000000 micros = 1.000000 seconds, plus 500 ns -> 1.000000500 s
    val epochNanosValue = 1000000500L
    val expectedInstant = java.time.Instant.ofEpochSecond(1L, 500L)

    for (dictEnabled <- Seq(true, false)) {
      withTempDir { dir =>
        val tablePath = new Path(s"${dir.getCanonicalPath}/ts_nanos_dict.parquet")
        val numRecords = 100
        val writer = createParquetWriter(schema, tablePath, dictionaryEnabled = dictEnabled)
        (0 until numRecords).foreach { i =>
          val record = new SimpleGroup(schema)
          // Every 7th row is null: interleaves null/value runs to force single-value path.
          if (i % 7 != 0) record.add(0, epochNanosValue)
          writer.write(record)
        }
        writer.close()

        withAllParquetReaders {
          val df = spark.read.schema(readSchema).parquet(tablePath.toString)
          val expected = (0 until numRecords).map { i =>
            if (i % 7 == 0) Row(null) else Row(expectedInstant)
          }
          checkAnswer(df, expected)
        }
      }
    }
  }

  /**
   * Writes 100 rows of `column` with the writer `options`, lets `corrupt` modify the bytes of
   * the written file, and returns the error of reading the file with the vectorized reader.
   */
  private def readCorruptedFile(column: String, options: Map[String, String])(
      corrupt: Array[Byte] => Unit): Throwable = {
    var error: Throwable = null
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark.range(100).selectExpr(column).coalesce(1).write.options(options).parquet(path)
      val file = dir.listFiles().filter(_.getName.endsWith(".parquet")).head
      val bytes = Files.readAllBytes(file.toPath)
      corrupt(bytes)
      Files.write(file.toPath, bytes)
      dir.listFiles().filter(_.getName.endsWith(".crc")).foreach(_.delete())

      withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "true") {
        // Before SPARK-59832 a truncated read never returned, so run it with a timeout. The test
        // thread waits interruptibly for the job, so it can be signaled directly.
        implicit val signaler: Signaler = ThreadSignaler
        error = intercept[SparkException] {
          failAfter(Span(60, Seconds))(spark.read.parquet(path).collect())
        }
      }
    }
    error
  }

  /**
   * Writes 100 rows of `column` to a single uncompressed data page, lets `corrupt` modify the
   * RLE section that starts with `03 00 00 00 C8 01 01` (the 4-byte length 3, then one RLE run
   * with header 100 << 1 and value 1), and returns the error of reading the file with the
   * vectorized reader. For a nullable INT32 column that is the definition levels; for a
   * BOOLEAN column written as a V2 page it is the RLE-encoded values.
   */
  private def readCorruptedRleSection(
      column: String,
      writerVersion: String = "PARQUET_1_0")(
      corrupt: (Array[Byte], Int) => Unit): Throwable = {
    val options = Map(
      ParquetOutputFormat.ENABLE_DICTIONARY -> "false",
      ParquetOutputFormat.WRITER_VERSION -> writerVersion,
      "compression" -> "uncompressed")
    readCorruptedFile(column, options) { bytes =>
      val section = Array[Byte](3, 0, 0, 0, 0xC8.toByte, 0x01, 1)
      val offset = bytes.indexOfSlice(section)
      assert(offset >= 0 && bytes.indexOfSlice(section, offset + 1) < 0)
      corrupt(bytes, offset)
    }
  }

  private def causes(e: Throwable): Seq[Throwable] =
    ExceptionUtils.getThrowableList(e).asScala.toSeq

  /** Sets the 4-byte length at `offset` to Int.MaxValue, far more than the rest of the page. */
  private def setMaxLength(bytes: Array[Byte], offset: Int): Unit =
    BytesUtils.intToBytes(Int.MaxValue).copyToArray(bytes, offset)

  /**
   * Checks that the page error is reported once with the column, directly on top of the
   * `ParquetDecodingException` about the invalid length.
   */
  private def assertInvalidLengthReportsColumn(e: Throwable, column: String): Unit = {
    val pageErrors =
      causes(e).filter(c => Option(c.getMessage).exists(_.startsWith("could not read page")))
    assert(pageErrors.size == 1, e)
    assert(pageErrors.head.getMessage.contains(s"in col [$column]"), e)
    assert(pageErrors.head.getCause.isInstanceOf[ParquetDecodingException], e)
    assert(pageErrors.head.getCause.getMessage.contains(
      s"Corrupted RLE data: invalid length ${Int.MaxValue}"), e)
  }

  test("SPARK-59832: vectorized reader fails on truncated definition levels") {
    // Shorten the run to 64 values (header 64 << 1 = varint 0x80 0x01).
    val e = readCorruptedRleSection("if(id < 0, null, cast(id as int)) as a") {
      (bytes, offset) => bytes(offset + 4) = 0x80.toByte
    }
    assert(causes(e).exists {
      case c: ParquetDecodingException => c.getMessage.contains("Corrupted RLE data")
      case _ => false
    }, e)
  }

  test("SPARK-59832: invalid definition level length reports the column") {
    val e = readCorruptedRleSection("if(id < 0, null, cast(id as int)) as a")(setMaxLength)
    assertInvalidLengthReportsColumn(e, "a")
  }

  test("SPARK-59832: invalid length of RLE booleans in a V2 page reports the column") {
    val e = readCorruptedRleSection("id >= 0 as b", writerVersion = "PARQUET_2_0")(setMaxLength)
    assertInvalidLengthReportsColumn(e, "b")
  }

  test("SPARK-59854: a ZSTD page that cannot be decompressed reports the column") {
    Seq(PageType.DATA_PAGE -> false, PageType.DICTIONARY_PAGE -> true).foreach {
      case (pageType, dictionary) =>
        val options = Map(
          ParquetOutputFormat.ENABLE_DICTIONARY -> dictionary.toString,
          "compression" -> "zstd")
        val e = readCorruptedFile("cast(id % 10 as int) as a", options) { bytes =>
          // The first page of the only column chunk starts right after the magic number.
          val start = ParquetFileWriter.MAGIC.length
          val in = new ByteArrayInputStream(bytes, start, bytes.length - start)
          assert(Util.readPageHeader(in).getType == pageType)
          // Invert the first bytes of the page, the ZSTD frame magic number.
          val pageStart = bytes.length - in.available()
          (pageStart until pageStart + 4).foreach(i => bytes(i) = (~bytes(i)).toByte)
        }
        assert(causes(e).exists(c =>
          Option(c.getMessage).exists(_.contains("[a] optional int32 a"))), e)
    }
  }

  test("SPARK-62917: Close the output stream when a Parquet write task fails") {
    withSQLConf(
      "fs.file.impl" -> classOf[OutputStreamTrackingFileSystem].getName,
      "fs.file.impl.disable.cache" -> "true",
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "EXCEPTION") {
      withTempPath { dir =>
        val e = intercept[SparkException] {
          Seq(java.sql.Date.valueOf("1001-01-01")).toDF("dt").write.parquet(dir.getCanonicalPath)
        }
        assert(e.getCause.isInstanceOf[SparkUpgradeException])
        val streams = OutputStreamTrackingFileSystem.closedByPath.asScala
          .filter(_._1.toUri.getPath.startsWith(dir.getCanonicalPath))
        assert(streams.nonEmpty)
        assert(streams.filterNot(_._2).isEmpty)
      }
    }
  }

  test("SPARK-62917: Close all concurrent writers when an aborted stream fails to close") {
    Seq(0, 1).foreach { failing =>
      withSQLConf(
        "fs.file.impl" -> classOf[CloseFailingFileSystem].getName,
        "fs.file.impl.disable.cache" -> "true",
        CloseFailingFileSystem.FAILING_PATH_KEY -> s"/p=$failing/",
        SQLConf.MAX_CONCURRENT_OUTPUT_FILE_WRITERS.key -> "2",
        SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "EXCEPTION") {
        withTempPath { dir =>
          val df = Seq(
            (0, java.sql.Date.valueOf("2020-01-01")),
            (1, java.sql.Date.valueOf("2020-01-01")),
            (failing, java.sql.Date.valueOf("1001-01-01"))).toDF("p", "dt").coalesce(1)
          val e = intercept[SparkException] {
            df.write.partitionBy("p").parquet(dir.getCanonicalPath)
          }
          assert(e.getCause.isInstanceOf[SparkUpgradeException])
          val streams = OutputStreamTrackingFileSystem.closedByPath.asScala
            .filter(_._1.toUri.getPath.startsWith(dir.getCanonicalPath))
          assert(streams.size == 2)
          assert(streams.filterNot(_._2).isEmpty)
        }
      }
    }
  }

  test("SPARK-62917: Abort an abortable output stream when a Parquet write task fails") {
    withSQLConf(
      "fs.file.impl" -> classOf[AbortableFileSystem].getName,
      "fs.file.impl.disable.cache" -> "true",
      SQLConf.PARQUET_REBASE_MODE_IN_WRITE.key -> "EXCEPTION") {
      withTempPath { dir =>
        val e = intercept[SparkException] {
          Seq(java.sql.Date.valueOf("1001-01-01")).toDF("dt").write.parquet(dir.getCanonicalPath)
        }
        assert(e.getCause.isInstanceOf[SparkUpgradeException])
        val streams = AbortableFileSystem.endByPath.asScala
          .filter(_._1.toUri.getPath.startsWith(dir.getCanonicalPath))
        assert(streams.nonEmpty)
        assert(streams.values.forall(_ == "abort"))
      }
    }
  }

  private def binaryCaptureSchema: StructType = new StructType()
    .add("value", BinaryType)
    .add("elements", ArrayType(BinaryType))

  private def binaryCaptureRow: InternalRow =
    InternalRow(Array[Byte](0, -1, -128), new GenericArrayData(Array[Any](Array.emptyByteArray)))

  private def captureBinaryWrites(row: InternalRow): Seq[Binary] = {
    val consumer = mock(classOf[RecordConsumer])
    val support = new ParquetWriteSupport
    support.init(parquetWriterConf(binaryCaptureSchema))
    support.prepareForWrite(consumer)
    support.write(row)
    val argument = ArgumentCaptor.forClass(classOf[Binary])
    verify(consumer, times(2)).addBinary(argument.capture())
    argument.getAllValues.asScala.toSeq
  }

  private def assertCopiedBinaries(binaries: Seq[Binary]): Unit = {
    assert(binaries.forall(!_.isBackingBytesReused))
    assert(binaries.head.getBytes.sameElements(Array[Byte](0, -1, -128)))
    assert(binaries(1).length() == 0)
  }

  private def reusedBinarySchema: StructType = new StructType()
    .add("value", BinaryType)
    .add("nested", new StructType().add("value", BinaryType))
    .add("elements", ArrayType(BinaryType))
    .add("entries", MapType(StringType, BinaryType))

  private def checkReusedBinaryWrites(
      version: ParquetProperties.WriterVersion,
      dictionary: Boolean,
      dictionaryPageSize: Int,
      dictionaryPages: Boolean,
      plainPages: Boolean)(writeRow: (ParquetWriter[InternalRow], InternalRow) => Unit): Unit = {
    val expected = (0 until 1024).map { id =>
      id % 8 match {
        case 0 => null
        case 1 => Array.emptyByteArray
        case 2 => Array[Byte](0, -1, -128, 127)
        case 3 => (0 until 256).map(_.toByte).toArray
        case 4 if id >= 256 =>
          Array(id.toByte, (id >> 8).toByte) ++ Array.fill[Byte](128)(-1)
        case 5 if id >= 256 => Array.fill[Byte](8192)(-128)
        case _ => Array[Byte](0, 1, 0)
      }
    }
    withTempPath { dir =>
      val conf = parquetWriterConf(reusedBinarySchema)
      val path = new Path(dir.toURI.toString, "part-r-0.parquet")
      val writer = new InternalRowParquetWriterBuilder(HadoopOutputFile.fromPath(path, conf))
        .withConf(conf)
        .withWriterVersion(version)
        .withCompressionCodec(SNAPPY)
        .withDictionaryEncoding(dictionary)
        .withDictionaryPageSize(dictionaryPageSize)
        .withPageRowCountLimit(64)
        .withMinRowCountForPageSizeCheck(1)
        .withMaxRowCountForPageSizeCheck(64)
        .build()
      try {
        expected.foreach { bytes =>
          val value = Option(bytes).map(_.clone()).orNull
          val input = InternalRow(value, InternalRow(value),
            new GenericArrayData(Array[Any](value)),
            new ArrayBasedMapData(new GenericArrayData(Array[Any](UTF8String.fromString("key"))),
              new GenericArrayData(Array[Any](value))))
          writeRow(writer, input)
        }
      } finally {
        writer.close()
      }

      withAllParquetReaders {
        checkAnswer(spark.read.parquet(dir.toString),
          expected.map(value => Row(value, Row(value), Seq(value), Map("key" -> value))))
      }
      val reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))
      try {
        val blocks = reader.getFooter.getBlocks
        assert(blocks.size() == 1)
        val ordering: Ordering[Binary] =
          Ordering.comparatorToOrdering(UNSIGNED_LEXICOGRAPHICAL_BINARY_COMPARATOR)
        val values = expected.filter(_ != null).map(Binary.fromConstantByteArray)
        val columns = blocks.get(0).getColumns.asScala.filter(_.getPath.toArray.last != "key")
        assert(columns.size == 4)
        columns.foreach { column =>
          val encodings = column.getEncodingStats
          assert(encodings.hasDictionaryEncodedPages == dictionaryPages)
          assert(encodings.hasNonDictionaryEncodedPages == plainPages)
          assert(column.getStatistics.genericGetMin == values.min(ordering))
          assert(column.getStatistics.genericGetMax == values.max(ordering))
          assert(column.getStatistics.getNumNulls == expected.count(_ == null))
        }
      } finally {
        reader.close()
      }
    }
  }
}

class JobCommitFailureParquetOutputCommitter(outputPath: Path, context: TaskAttemptContext)
  extends ParquetOutputCommitter(outputPath, context) {

  override def commitJob(jobContext: JobContext): Unit = {
    sys.error("Intentional exception for testing purposes")
  }
}

class TaskCommitFailureParquetOutputCommitter(outputPath: Path, context: TaskAttemptContext)
  extends ParquetOutputCommitter(outputPath, context) {

  override def commitTask(context: TaskAttemptContext): Unit = {
    sys.error("Intentional exception for testing purposes")
  }
}

/** A local file system that records whether each output stream it creates is closed. */
class OutputStreamTrackingFileSystem extends LocalFileSystem {
  override def create(
      f: Path,
      permission: FsPermission,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable): FSDataOutputStream = {
    val out = super.create(f, permission, overwrite, bufferSize, replication, blockSize, progress)
    OutputStreamTrackingFileSystem.closedByPath.put(f, false)
    new FSDataOutputStream(out, null) {
      override def close(): Unit = {
        super.close()
        OutputStreamTrackingFileSystem.closedByPath.put(f, true)
      }
    }
  }
}

object OutputStreamTrackingFileSystem {
  val closedByPath = new ConcurrentHashMap[Path, Boolean]()
}

/** A tracking file system whose streams fail after closing when their path has the given part. */
class CloseFailingFileSystem extends OutputStreamTrackingFileSystem {
  override def create(
      f: Path,
      permission: FsPermission,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable): FSDataOutputStream = {
    val out = super.create(f, permission, overwrite, bufferSize, replication, blockSize, progress)
    if (f.toString.contains(getConf.get(CloseFailingFileSystem.FAILING_PATH_KEY))) {
      new FSDataOutputStream(out, null) {
        override def close(): Unit = {
          super.close()
          throw new IOException(s"Failed to close $f")
        }
      }
    } else {
      out
    }
  }
}

object CloseFailingFileSystem {
  val FAILING_PATH_KEY = "test.closeFailingFileSystem.failingPath"
}

/** A local file system whose streams can be aborted, like S3A's, and record how they end. */
class AbortableFileSystem extends LocalFileSystem {
  override def create(
      f: Path,
      permission: FsPermission,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable): FSDataOutputStream = {
    val out = super.create(f, permission, overwrite, bufferSize, replication, blockSize, progress)
    new FSDataOutputStream(out, null) {
      override def hasCapability(capability: String): Boolean =
        capability == StreamCapabilities.ABORTABLE_STREAM || super.hasCapability(capability)

      override def close(): Unit = {
        super.close()
        AbortableFileSystem.endByPath.put(f, "close")
      }

      override def abort(): Abortable.AbortableResult = {
        getWrappedStream.close()
        AbortableFileSystem.endByPath.put(f, "abort")
        null
      }
    }
  }
}

object AbortableFileSystem {
  val endByPath = new ConcurrentHashMap[Path, String]()
}

case class VerifyNoAdditionalScanOutputExec(override val child: SparkPlan) extends UnaryExecNode {
  override def doExecute(): RDD[InternalRow] = {
    val childOutputTypes = child.output.map(_.dataType)
    child.executeColumnar().foreachPartition { batches =>
      batches.foreach { input =>
        0.until(input.numCols).foreach { index =>
          assert(childOutputTypes(index) == input.column(index).dataType,
            "Found additional columns in the ColumnarBatch that are not present in output schema")
        }
      }
    }
    sparkContext.emptyRDD[InternalRow]
  }
  override def output: Seq[Attribute] = Nil
  override def withNewChildInternal(newChild: SparkPlan): VerifyNoAdditionalScanOutputExec =
    copy(child = newChild)
}
