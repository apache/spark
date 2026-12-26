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

import java.io.{File, IOException}
import java.util.{Optional, PrimitiveIterator}

import scala.collection.mutable.ArrayBuffer
import scala.language.implicitConversions
import scala.util.control.NonFatal

import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapred.FileSplit
import org.apache.hadoop.mapreduce.TaskAttemptID
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl
import org.apache.parquet.bytes.BytesInput
import org.apache.parquet.column.{ColumnDescriptor, Encoding, ParquetProperties}
import org.apache.parquet.column.impl.ColumnWriteStoreV1
import org.apache.parquet.column.page._
import org.apache.parquet.column.page.mem.{MemPageReader, MemPageStore}
import org.apache.parquet.column.statistics.Statistics
import org.apache.parquet.hadoop.ParquetInputFormat
import org.apache.parquet.io.ParquetDecodingException
import org.apache.parquet.io.api.Binary
import org.apache.parquet.schema.{MessageType, MessageTypeParser}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import org.apache.spark.TestUtils
import org.apache.spark.memory.MemoryMode
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{RowOrdering, SpecificInternalRow}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.execution.datasources.parquet.SpecificParquetRecordReaderBase.ParquetRowGroupReader
import org.apache.spark.sql.execution.vectorized.ColumnVectorUtils
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.types.variant.VariantBuilder
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.collection.Utils.createArray

/**
 * A test suite on the vectorized Parquet reader. Unlike `ParquetIOSuite`, this focuses on
 * low-level decoding logic covering column index, dictionary, different batch and page sizes, etc.
 */
class ParquetVectorizedSuite extends ParquetTest with SharedSparkSession {
  private val VALUES: Seq[String] = ('a' to 'z').map(_.toString)
  private val NUM_VALUES: Int = VALUES.length
  private val BATCH_SIZE_CONFIGS: Seq[Int] = Seq(1, 3, 5, 7, 10, 20, 40)
  private val PAGE_SIZE_CONFIGS: Seq[Seq[Int]] = Seq(Seq(6, 6, 7, 7), Seq(4, 9, 4, 9))
  // The definition levels of 4 non-null values: the length 2, then an RLE run of 4 x 1.
  private val fourNonNullValues = Array[Byte](2, 0, 0, 0, 4 << 1, 1)
  // One non-null value: the definition levels (length 2, an RLE run of 1 x 1), then the
  // dictionary ids (bit width 2, an RLE run of 1 x 0).
  private val oneValueWithDictionaryId0 = Array[Byte](2, 0, 0, 0, 2, 1, 2, 2, 0)

  implicit def toStrings(ints: Seq[Int]): Seq[String] = ints.map(i => ('a' + i).toChar.toString)

  test("primitive type - no column index") {
    BATCH_SIZE_CONFIGS.foreach { batchSize =>
      PAGE_SIZE_CONFIGS.foreach { pageSizes =>
        Seq(true, false).foreach { dictionaryEnabled =>
          testPrimitiveString(None, None, pageSizes, VALUES, batchSize,
            dictionaryEnabled = dictionaryEnabled)
        }
      }
    }
  }

  test("primitive type - column index with ranges") {
    BATCH_SIZE_CONFIGS.foreach { batchSize =>
      PAGE_SIZE_CONFIGS.foreach { pageSizes =>
        Seq(true, false).foreach { dictionaryEnabled =>
          var ranges = Seq((0L, 9L))
          testPrimitiveString(None, Some(ranges), pageSizes, 0 to 9, batchSize,
            dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((30, 50))
          testPrimitiveString(None, Some(ranges), pageSizes, Seq.empty, batchSize,
            dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((15, 25))
          testPrimitiveString(None, Some(ranges), pageSizes, 15 to 19, batchSize,
            dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((19, 20))
          testPrimitiveString(None, Some(ranges), pageSizes, 19 to 20, batchSize,
            dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((0, 3), (5, 7), (15, 18))
          testPrimitiveString(None, Some(ranges), pageSizes,
            toStrings(Seq(0, 1, 2, 3, 5, 6, 7, 15, 16, 17, 18)),
            batchSize, dictionaryEnabled = dictionaryEnabled)
        }
      }
    }
  }

  test("primitive type - column index with ranges and nulls") {
    BATCH_SIZE_CONFIGS.foreach { batchSize =>
      PAGE_SIZE_CONFIGS.foreach { pageSizes =>
        Seq(true, false).foreach { dictionaryEnabled =>
          val valuesWithNulls = VALUES.zipWithIndex.map {
            case (v, i) => if (i % 2 == 0) null else v
          }
          testPrimitiveString(None, None, pageSizes, valuesWithNulls, batchSize, valuesWithNulls,
            dictionaryEnabled)

          val ranges = Seq((5L, 7L))
          testPrimitiveString(None, Some(ranges), pageSizes, Seq("f", null, "h"),
            batchSize, valuesWithNulls, dictionaryEnabled)
        }
      }
    }
  }

  test("primitive type - column index with ranges and first row indexes") {
    BATCH_SIZE_CONFIGS.foreach { batchSize =>
      Seq(true, false).foreach { dictionaryEnabled =>
        // Single page
        val firstRowIndex = 10
        var ranges = Seq((0L, 9L))
        testPrimitiveString(Some(Seq(firstRowIndex)), Some(ranges), Seq(VALUES.length),
          Seq.empty, batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((15, 25))
        testPrimitiveString(Some(Seq(firstRowIndex)), Some(ranges), Seq(VALUES.length),
          5 to 15, batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((15, 35))
        testPrimitiveString(Some(Seq(firstRowIndex)), Some(ranges), Seq(VALUES.length),
          5 to 19, batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((15, 39))
        testPrimitiveString(Some(Seq(firstRowIndex)), Some(ranges), Seq(VALUES.length),
          5 to 19, batchSize, dictionaryEnabled = dictionaryEnabled)

        // Row indexes:  [ [10, 16), [20, 26), [30, 37), [40, 47) ]
        // Values:       [ [0,  6),  [6,  12), [12, 19), [19, 26) ]
        var pageSizes = Seq(6, 6, 7, 7)
        var firstRowIndexes = Seq(10L, 20, 30, 40)

        ranges = Seq((0L, 9L))
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq.empty, batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((15, 25))
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          5 to 9, batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((15, 35))
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          5 to 14, batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((15, 60))
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          5 to 19, batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((12, 22), (28, 38))
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          toStrings(Seq(2, 3, 4, 5, 6, 7, 8, 12, 13, 14, 15, 16, 17, 18)), batchSize,
          dictionaryEnabled = dictionaryEnabled)

        // Row indexes: [ [10, 11), [40, 52), [100, 112), [200, 201) ]
        // Values:      [ [0, 1),   [1, 13),  [13, 25),   [25, 26]   ]
        pageSizes = Seq(1, 12, 12, 1)
        firstRowIndexes = Seq(10L, 40, 100, 200)
        ranges = Seq((0L, 9L))
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq.empty, batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((300, 350))
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq.empty, batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((50, 80))
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          (11 to 12), batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((0, 150))
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          0 to 24, batchSize, dictionaryEnabled = dictionaryEnabled)

        // with nulls
        val valuesWithNulls = VALUES.zipWithIndex.map {
          case (v, i) => if (i % 2 == 0) null else v
        }
        ranges = Seq((20, 45)) // select values in [1, 5]
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq("b", null, "d", null, "f"), batchSize, valuesWithNulls,
          dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((8, 12), (80, 104))
        testPrimitiveString(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq(null, "n", null, "p", null, "r"), batchSize, valuesWithNulls,
          dictionaryEnabled = dictionaryEnabled)
      }
    }
  }

  test("nested type - single page, no column index") {
    (1 to 4).foreach { batchSize =>
      Seq(true, false).foreach { dictionaryEnabled =>
        testNestedStringArrayOneLevel(None, None, Seq(4),
          Seq(Seq("a", "b", "c", "d")),
          Seq(0, 1, 1, 1), Seq(3, 3, 3, 3), Seq("a", "b", "c", "d"), batchSize,
          dictionaryEnabled = dictionaryEnabled)

        testNestedStringArrayOneLevel(None, None, Seq(4),
          Seq(Seq("a", "b"), Seq("c", "d")),
          Seq(0, 1, 0, 1), Seq(3, 3, 3, 3), Seq("a", "b", "c", "d"), batchSize,
          dictionaryEnabled = dictionaryEnabled)

        testNestedStringArrayOneLevel(None, None, Seq(4),
          Seq(Seq("a"), Seq("b"), Seq("c"), Seq("d")),
          Seq(0, 0, 0, 0), Seq(3, 3, 3, 3), Seq("a", "b", "c", "d"), batchSize,
          dictionaryEnabled = dictionaryEnabled)

        testNestedStringArrayOneLevel(None, None, Seq(4),
          Seq(Seq("a"), Seq(null), Seq("c"), Seq(null)),
          Seq(0, 0, 0, 0), Seq(3, 2, 3, 2), Seq("a", null, "c", null), batchSize,
          dictionaryEnabled = dictionaryEnabled)

        testNestedStringArrayOneLevel(None, None, Seq(4),
          Seq(Seq("a"), Seq(null, null, null)),
          Seq(0, 0, 1, 1), Seq(3, 2, 2, 2), Seq("a", null, null, null), batchSize,
          dictionaryEnabled = dictionaryEnabled)

        testNestedStringArrayOneLevel(None, None, Seq(6),
          Seq(Seq("a"), Seq(null, null, null), null, Seq()),
          Seq(0, 0, 1, 1, 0, 0), Seq(3, 2, 2, 2, 0, 1), Seq("a", null, null, null, null, null),
          batchSize, dictionaryEnabled = dictionaryEnabled)

        testNestedStringArrayOneLevel(None, None, Seq(8),
          Seq(Seq("a"), Seq(), Seq(), null, Seq("b", null, "c"), null),
          Seq(0, 0, 0, 0, 0, 1, 1, 0), Seq(3, 1, 1, 0, 3, 2, 3, 0),
          Seq("a", null, null, null, "b", null, "c", null), batchSize,
          dictionaryEnabled = dictionaryEnabled)
      }
    }
  }

  test("nested type - multiple page, no column index") {
    BATCH_SIZE_CONFIGS.foreach { batchSize =>
      Seq(Seq(2, 3, 2, 3)).foreach { pageSizes =>
        Seq(true, false).foreach { dictionaryEnabled =>
          testNestedStringArrayOneLevel(None, None, pageSizes,
            Seq(Seq("a"), Seq(), Seq("b", null, "c"), Seq("d", "e"), Seq(null), Seq(), null),
            Seq(0, 0, 0, 1, 1, 0, 1, 0, 0, 0), Seq(3, 1, 3, 2, 3, 3, 3, 2, 1, 0),
            Seq("a", null, "b", null, "c", "d", "e", null, null, null), batchSize,
            dictionaryEnabled = dictionaryEnabled)
        }
      }
    }
  }

  test("nested type - multiple page, no column index, batch span multiple pages") {
    (1 to 6).foreach { batchSize =>
      Seq(true, false).foreach { dictionaryEnabled =>
        // a list across multiple pages
        testNestedStringArrayOneLevel(None, None, Seq(1, 5),
          Seq(Seq("a"), Seq("b", "c", "d", "e", "f")),
          Seq(0, 0, 1, 1, 1, 1), Seq.fill(6)(3), Seq("a", "b", "c", "d", "e", "f"), batchSize,
          dictionaryEnabled = dictionaryEnabled)

        testNestedStringArrayOneLevel(None, None, Seq(1, 3, 2),
          Seq(Seq("a"), Seq("b", "c", "d"), Seq("e", "f")),
          Seq(0, 0, 1, 1, 0, 1), Seq.fill(6)(3), Seq("a", "b", "c", "d", "e", "f"), batchSize,
          dictionaryEnabled = dictionaryEnabled)

        testNestedStringArrayOneLevel(None, None, Seq(2, 2, 2),
          Seq(Seq("a", "b"), Seq("c", "d"), Seq("e", "f")),
          Seq(0, 1, 0, 1, 0, 1), Seq.fill(6)(3), Seq("a", "b", "c", "d", "e", "f"), batchSize,
          dictionaryEnabled = dictionaryEnabled)
      }
    }
  }

  test("nested type - RLE encoding") {
    (1 to 8).foreach { batchSize =>
      Seq(Seq(26), Seq(4, 3, 11, 4, 4), Seq(18, 8)).foreach { pageSizes =>
        Seq(true, false).foreach { dictionaryEnabled =>
          testNestedStringArrayOneLevel(None, None, pageSizes,
            (0 to 6).map(i => Seq(('a' + i).toChar.toString)) ++
                Seq((7 to 17).map(i => ('a' + i).toChar.toString)) ++
                (18 to 25).map(i => Seq(('a' + i).toChar.toString)),
            Seq.fill(8)(0) ++ Seq.fill(10)(1) ++ Seq.fill(8)(0), Seq.fill(26)(3),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)
        }
      }
    }
  }

  test("nested type - column index with ranges") {
    (1 to 8).foreach { batchSize =>
      Seq(Seq(8), Seq(6, 2), Seq(1, 5, 2)).foreach { pageSizes =>
        Seq(true, false).foreach { dictionaryEnabled =>
          var ranges = Seq((1L, 2L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq("b", "c", "d", "e", "f"), Seq("g", "h")),
            Seq(0, 0, 1, 1, 1, 1, 0, 1), Seq.fill(8)(3),
            Seq("a", "b", "c", "d", "e", "f", "g", "h"),
            batchSize, dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((3L, 5L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(),
            Seq(0, 0, 1, 1, 1, 1, 0, 1), Seq.fill(8)(3),
            Seq("a", "b", "c", "d", "e", "f", "g", "h"),
            batchSize, dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((0L, 0L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq("a")),
            Seq(0, 0, 1, 1, 1, 1, 0, 1), Seq.fill(8)(3),
            Seq("a", "b", "c", "d", "e", "f", "g", "h"),
            batchSize, dictionaryEnabled = dictionaryEnabled)
        }
      }
    }
  }

  test("nested type - column index with ranges and RLE encoding") {
    BATCH_SIZE_CONFIGS.foreach { batchSize =>
      Seq(Seq(26), Seq(4, 3, 11, 4, 4), Seq(18, 8)).foreach { pageSizes =>
        Seq(true, false).foreach { dictionaryEnabled =>
          var ranges = Seq((0L, 2L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq("a"), Seq("b"), Seq("c")),
            Seq.fill(8)(0) ++ Seq.fill(10)(1) ++ Seq.fill(8)(0), Seq.fill(26)(3),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((4L, 6L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq("e"), Seq("f"), Seq("g")),
            Seq.fill(8)(0) ++ Seq.fill(10)(1) ++ Seq.fill(8)(0), Seq.fill(26)(3),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((6L, 9L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq("g")) ++ Seq((7 to 17).map(i => ('a' + i).toChar.toString)) ++
                Seq(Seq("s"), Seq("t")),
            Seq.fill(8)(0) ++ Seq.fill(10)(1) ++ Seq.fill(8)(0), Seq.fill(26)(3),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((4L, 6L), (14L, 20L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq("e"), Seq("f"), Seq("g"), Seq("y"), Seq("z")),
            Seq.fill(8)(0) ++ Seq.fill(10)(1) ++ Seq.fill(8)(0), Seq.fill(26)(3),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)
        }
      }
    }
  }

  test("nested type - column index with ranges and nulls") {
    BATCH_SIZE_CONFIGS.foreach { batchSize =>
      Seq(Seq(16), Seq(8, 8), Seq(4, 4, 4, 4), Seq(2, 6, 4, 4)).foreach { pageSizes =>
        Seq(true, false).foreach { dictionaryEnabled =>
          testNestedStringArrayOneLevel(None, None, pageSizes,
            Seq(Seq("a", null), Seq("c", "d"), Seq(), Seq("f", null, "h"),
              Seq("i", "j", "k", null), Seq(), null, null, Seq()),
            Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
            Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
            (0 to 15),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

          var ranges = Seq((0L, 15L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq("a", null), Seq("c", "d"), Seq(), Seq("f", null, "h"),
              Seq("i", "j", "k", null), Seq(), null, null, Seq()),
            Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
            Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
            (0 to 15),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((0L, 2L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq("a", null), Seq("c", "d"), Seq()),
            Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
            Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
            (0 to 15),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((3L, 7L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq("f", null, "h"), Seq("i", "j", "k", null), Seq(), null, null),
            Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
            Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
            (0 to 15),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((5, 12L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq(), null, null, Seq()),
            Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
            Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
            (0 to 15),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((5, 12L))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq(), null, null, Seq()),
            Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
            Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
            (0 to 15),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

          ranges = Seq((0L, 0L), (2, 3), (5, 7), (8, 10))
          testNestedStringArrayOneLevel(None, Some(ranges), pageSizes,
            Seq(Seq("a", null), Seq(), Seq("f", null, "h"), Seq(), null, null, Seq()),
            Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
            Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
            (0 to 15),
            batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)
        }
      }
    }
  }

  test("nested type - column index with ranges, nulls and first row indexes") {
    BATCH_SIZE_CONFIGS.foreach { batchSize =>
      Seq(true, false).foreach { dictionaryEnabled =>
        val pageSizes = Seq(4, 4, 4, 4)
        val firstRowIndexes = Seq(10L, 20, 30, 40)
        var ranges = Seq((0L, 5L))
        testNestedStringArrayOneLevel(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq(),
          Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
          Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
          (0 to 15),
          batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((5L, 15))
        testNestedStringArrayOneLevel(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq(Seq("a", null), Seq("c", "d")),
          Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
          Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
          (0 to 15),
          batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((25, 28))
        testNestedStringArrayOneLevel(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq(),
          Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
          Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
          (0 to 15),
          batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((35, 45))
        testNestedStringArrayOneLevel(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq(Seq(), null, null, Seq()),
          Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
          Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
          (0 to 15),
          batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((45, 55))
        testNestedStringArrayOneLevel(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq(),
          Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
          Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
          (0 to 15),
          batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((45, 55))
        testNestedStringArrayOneLevel(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq(),
          Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
          Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
          (0 to 15),
          batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)

        ranges = Seq((15, 29), (31, 35))
        testNestedStringArrayOneLevel(Some(firstRowIndexes), Some(ranges), pageSizes,
          Seq(Seq(), Seq("f", null, "h")),
          Seq(0, 1, 0, 1, 0, 0, 1, 1, 0, 1, 1, 1, 0, 0, 0, 0),
          Seq(3, 2, 3, 3, 1, 3, 2, 3, 3, 3, 3, 2, 1, 0, 0, 1),
          (0 to 15),
          batchSize = batchSize, dictionaryEnabled = dictionaryEnabled)
      }
    }
  }

  test("SPARK-60490: primitive type - PLAIN page followed by a dictionary page in the same batch") {
    val parquetSchema = MessageTypeParser.parseMessageType(
      "message root { optional int32 a; }")
    val ty = parquetSchema.asGroupType().getType("a").asPrimitiveType()
    val cd = new ColumnDescriptor(Array("a"), ty, 0, 1)
    // The dictionary page repeats values, otherwise the writer falls back to PLAIN.
    val dictValues = Seq.fill(5)(7) :+ 8
    val readStore = writeMixedEncodingPages(parquetSchema, cd, maxDefinitionLevel = 1, Seq(
      EncodedPage(Seq.fill(3)(0), Seq.fill(3)(1), Seq(1, 2, 3), dictionaryEncoded = false),
      EncodedPage(Seq.fill(6)(0), Seq.fill(6)(1), dictValues, dictionaryEncoded = true)))
    // Any batch size above 3 reads the PLAIN page and the start of the dictionary page into the
    // same batch.
    for (batchSize <- 4 to 9; useOffHeap <- Seq(false, true)) {
      checkAnswer(9, parquetSchema, readStore, (Seq(1, 2, 3) ++ dictValues).map(Row(_)),
        batchSize, useOffHeap = useOffHeap)
    }
  }

  test("SPARK-60490: nested type - PLAIN page followed by a dictionary page in the same batch") {
    val (parquetSchema, cd) = arraySchema("int32")
    // One element per row: the batch holds no more values than rows.
    val singleElementValues = Seq.fill(5)(7) :+ 8
    val singleElementStore = writeMixedEncodingPages(parquetSchema, cd, maxDefinitionLevel = 3,
      Seq(
        EncodedPage(Seq(0, 0), Seq(3, 3), Seq(1, 2), dictionaryEncoded = false),
        EncodedPage(Seq.fill(6)(0), Seq.fill(6)(3), singleElementValues,
          dictionaryEncoded = true)))
    for (batchSize <- 3 to 8; useOffHeap <- Seq(false, true)) {
      checkAnswer(8, parquetSchema, singleElementStore,
        (Seq(1, 2) ++ singleElementValues).map(i => Row(Seq(i))), batchSize,
        useOffHeap = useOffHeap)
    }
  }

  test("SPARK-60490: nested type - PLAIN page followed by a dictionary page, multi-element rows") {
    val (parquetSchema, cd) = arraySchema("int32")
    // Five elements per row: the batch holds more values than rows.
    val rls = Seq(0, 1, 1, 1, 1, 0, 1, 1, 1, 1)
    val multiElementValues = Seq.fill(5)(7) ++ Seq.fill(5)(8)
    val multiElementStore = writeMixedEncodingPages(parquetSchema, cd, maxDefinitionLevel = 3, Seq(
      EncodedPage(rls, Seq.fill(10)(3), 1 to 10, dictionaryEncoded = false),
      EncodedPage(rls, Seq.fill(10)(3), multiElementValues, dictionaryEncoded = true)))
    for (batchSize <- 3 to 4; useOffHeap <- Seq(false, true)) {
      checkAnswer(4, parquetSchema, multiElementStore,
        ((1 to 10) ++ multiElementValues).grouped(5).map(Row(_)).toSeq, batchSize,
        useOffHeap = useOffHeap)
    }
  }

  test("SPARK-60490: PLAIN page followed by a dictionary page in the same batch, with row ranges") {
    // Row ranges skip rows at the start of both pages, so the first rows a batch reads from the
    // dictionary page are not the first rows of the page, and a batch can start in the middle of
    // the dictionary page.
    val ranges = Some(Seq((1L, 1L), (4L, 8L)))
    val primitiveSchema = MessageTypeParser.parseMessageType(
      "message root { optional int32 a; }")
    val ty = primitiveSchema.asGroupType().getType("a").asPrimitiveType()
    val primitiveStore = writeMixedEncodingPages(primitiveSchema,
      new ColumnDescriptor(Array("a"), ty, 0, 1), maxDefinitionLevel = 1, Seq(
        EncodedPage(Seq.fill(3)(0), Seq.fill(3)(1), Seq(1, 2, 3), dictionaryEncoded = false),
        EncodedPage(Seq.fill(6)(0), Seq.fill(6)(1), Seq(7, 7, 7, 7, 7, 8),
          dictionaryEncoded = true)),
      ranges)
    for (batchSize <- 1 to 6; useOffHeap <- Seq(false, true)) {
      checkAnswer(6, primitiveSchema, primitiveStore, Seq(2, 7, 7, 7, 7, 8).map(Row(_)),
        batchSize, useOffHeap = useOffHeap)
    }

    val (nestedSchema, cd) = arraySchema("int32")
    val rls = Seq(0, 1, 0, 1, 0, 1)
    val nestedStore = writeMixedEncodingPages(nestedSchema, cd, maxDefinitionLevel = 3, Seq(
      EncodedPage(rls, Seq.fill(6)(3), 1 to 6, dictionaryEncoded = false),
      EncodedPage(rls ++ rls, Seq.fill(12)(3), Seq.fill(10)(7) ++ Seq(8, 8),
        dictionaryEncoded = true)),
      ranges)
    val nestedExpected = Seq(Seq(3, 4), Seq(7, 7), Seq(7, 7), Seq(7, 7), Seq(7, 7), Seq(8, 8))
    for (batchSize <- 1 to 6; useOffHeap <- Seq(false, true)) {
      checkAnswer(6, nestedSchema, nestedStore, nestedExpected.map(Row(_)), batchSize,
        useOffHeap = useOffHeap)
    }
  }

  test("SPARK-60490: nested type - dictionary, PLAIN and dictionary pages in the same batch") {
    // A string array column whose pages fall back from dictionary to PLAIN and then return to
    // dictionary encoding. Some writers do this, unlike parquet-mr, whose fallback to PLAIN is
    // permanent for the column chunk.
    val (parquetSchema, cd) = arraySchema("binary", Some("UTF8"))
    val rls = Seq(0, 1, 1, 0, 1)
    val dls = Seq.fill(5)(3)
    val readStore = writeMixedEncodingPages(parquetSchema, cd, maxDefinitionLevel = 3, Seq(
      EncodedPage(rls, dls, Seq("x", "x", "x", "x", "y"), dictionaryEncoded = true),
      EncodedPage(rls, dls, Seq("a", "b", "c", "d", "e"), dictionaryEncoded = false),
      EncodedPage(rls, dls, Seq("x", "y", "y", "y", "y"), dictionaryEncoded = true)))
    val expected = Seq(
      Seq("x", "x", "x"), Seq("x", "y"),
      Seq("a", "b", "c"), Seq("d", "e"),
      Seq("x", "y", "y"), Seq("y", "y")).map(Row(_))
    for (batchSize <- 1 to 6; useOffHeap <- Seq(false, true)) {
      checkAnswer(6, parquetSchema, readStore, expected, batchSize, useOffHeap = useOffHeap)
    }
  }

  test("SPARK-59831: BYTE_STREAM_SPLIT page of a required column with a wrong value count") {
    // A required column has no definition levels, so its page value count must match the
    // encoded values exactly. The page has 3 encoded values but claims 4. The batch size is
    // smaller than the page, so that the page is rejected when it is initialized rather than
    // when a read runs past its last encoded value.
    val parquetSchema = MessageTypeParser.parseMessageType(
      "message root { required float a; }")
    val ty = parquetSchema.asGroupType().getType("a").asPrimitiveType()
    val cd = new ColumnDescriptor(Array("a"), ty, 0, 0)
    // BYTE_STREAM_SPLIT stores byte b of value i at b * (number of values) + i.
    val values = Seq(1.0f, 2.0f, 3.0f)
    val data = new Array[Byte](4 * values.length)
    values.zipWithIndex.foreach { case (v, i) =>
      val bits = java.lang.Float.floatToIntBits(v)
      (0 until 4).foreach(b => data(b * values.length + i) = (bits >> (8 * b)).toByte)
    }

    Seq(false, true).foreach { pageV2 =>
      val memPageStore = new MemPageStore(4)
      val pageWriter = memPageStore.getPageWriter(cd)
      if (pageV2) {
        pageWriter.writePageV2(4, 0, 4, BytesInput.empty(), BytesInput.empty(),
          Encoding.BYTE_STREAM_SPLIT, BytesInput.from(data), Statistics.createStats(ty))
      } else {
        pageWriter.writePage(BytesInput.from(data), 4, 4, Statistics.createStats(ty),
          Encoding.RLE, Encoding.RLE, Encoding.BYTE_STREAM_SPLIT)
      }
      val recordReader = new VectorizedParquetRecordReader(
        DateTimeUtils.getZoneId("EST"), "CORRECTED", "UTC", "CORRECTED", "UTC", true, 2)
      try {
        recordReader.initialize(parquetSchema, parquetSchema,
          TestParquetRowGroupReader(Seq(TestPageReadStore(memPageStore, Seq(0L)))), 4)
        val e = intercept[ParquetDecodingException](recordReader.nextKeyValue())
        assert(e.getMessage.contains("3 encoded values do not match the page value count 4"),
          s"page v2: $pageV2")
      } finally {
        recordReader.close()
      }
    }
  }

  test("SPARK-59832: a corrupted dictionary page reports the column") {
    // A PLAIN INT32 dictionary page that declares 3 entries but holds only 2.
    val e = readCorruptedPage("int32", Some(new DictionaryPage(
      BytesInput.from(Array[Byte](1, 0, 0, 0, 2, 0, 0, 0)), 3, Encoding.PLAIN_DICTIONARY)),
      oneValueWithDictionaryId0, 1, Encoding.RLE_DICTIONARY)
    assert(e.getMessage.contains("could not decode the dictionary for [a]"), e.getMessage)
    assert(e.getMessage.contains(e.getCause.getMessage), e.getMessage)
    assert(e.getCause.isInstanceOf[ParquetDecodingException], e)
  }

  test("SPARK-60262: a column requested twice fails instead of leaving a vector unwritten") {
    // The requested schema lists column `a` twice, as it would if two requested fields selected
    // it, one by field id and one by name. Parquet's own page stores hand out a single page reader
    // per column, which every reader of that column shares, so the reader of the first copy drains
    // the pages and the reader of the second finds none. `MemPageStore` would give each its own.
    val fileSchema = MessageTypeParser.parseMessageType("message root { optional int32 a; }")
    val requestedSchema = MessageTypeParser.parseMessageType(
      "message root { optional int32 a; optional int32 a; }")
    val ty = fileSchema.asGroupType().getType("a").asPrimitiveType()
    val cd = new ColumnDescriptor(Array("a"), ty, 0, 1)
    val memPageStore = new MemPageStore(3)
    // Three non-null values: the definition levels (length 2, an RLE run of 3 x 1), then the
    // PLAIN int32 values 1, 2 and 3.
    memPageStore.getPageWriter(cd).writePage(
      BytesInput.from(Array[Byte](2, 0, 0, 0, 6, 1, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0)), 3, 3,
      Statistics.createStats(ty), Encoding.RLE, Encoding.RLE, Encoding.PLAIN)
    val sharedReader = memPageStore.getPageReader(cd)
    val sharedStore = new PageReadStore {
      override def getPageReader(descriptor: ColumnDescriptor): PageReader = sharedReader
      override def getRowCount: Long = 3
    }
    val recordReader = new VectorizedParquetRecordReader(
      DateTimeUtils.getZoneId("EST"), "CORRECTED", "UTC", "CORRECTED", "UTC", true, 3)
    try {
      recordReader.initialize(fileSchema, requestedSchema,
        TestParquetRowGroupReader(Seq(TestPageReadStore(sharedStore, Seq(0L)))), 3)
      val e = intercept[ParquetDecodingException](recordReader.nextKeyValue())
      assert(e.getMessage.contains("ran out of pages"), e.getMessage)
      assert(e.getMessage.contains("[a]"), e.getMessage)
    } finally {
      recordReader.close()
    }
  }

  test("SPARK-59854: a decoding error in a batch reports the page and the column") {
    Seq(
      // Dictionary ids (bit width 1) with an RLE run of only 2 of the 4 values.
      ("Corrupted RLE data: reading past the end of the encoded values", Some(new DictionaryPage(
        BytesInput.from(Array[Byte](1, 0, 0, 0, 2, 0, 0, 0)), 2, Encoding.PLAIN_DICTIONARY)),
        Array[Byte](1, 2 << 1, 0), Encoding.RLE_DICTIONARY),
      // 2 of the 4 PLAIN values.
      ("Failed to read 16 bytes", None, Array[Byte](1, 0, 0, 0, 2, 0, 0, 0), Encoding.PLAIN),
      // A DELTA_BINARY_PACKED block of 128 values in 4 mini blocks, with 4 values and the first
      // value 0, then the min delta 0 and the mini block bit widths 65, 0, 0 and 0. The second
      // value unpacks the first mini block.
      ("Invalid DELTA_BINARY_PACKED mini block bit width: 65 (must be at most 64)", None,
        Array[Byte](0x80.toByte, 1, 4, 4, 0, 0, 65, 0, 0, 0), Encoding.DELTA_BINARY_PACKED)
    ).foreach { case (error, dictionaryPage, values, encoding) =>
      val e = readCorruptedPage("int32", dictionaryPage, fourNonNullValues ++ values, 4, encoding)
      assert(e.getMessage.startsWith("could not decode page Page [bytes.size="), e.getMessage)
      assert(e.getMessage.contains(s"in col [a] optional int32 a: $error"), e.getMessage)
      assert(e.getCause.isInstanceOf[ParquetDecodingException], e)
      assert(e.getCause.getMessage == error, e)
    }
  }

  test("SPARK-59854: a dictionary that cannot be decoded reports the column") {
    Seq(
      // A dictionary page with an encoding that has no dictionary. The size and the entries of a
      // PLAIN dictionary page are checked before it is decoded, see SPARK-60316.
      ("int32", new DictionaryPage(BytesInput.from(Array[Byte](1, 0, 0, 0)), 1,
        Encoding.DELTA_BINARY_PACKED), classOf[UnsupportedOperationException])
    ).foreach { case (columnType, dictionaryPage, errorClass) =>
      val e = readCorruptedPage(columnType, Some(dictionaryPage), oneValueWithDictionaryId0, 1,
        Encoding.RLE_DICTIONARY)
      assert(e.getMessage.startsWith(
        s"could not decode the dictionary for [a] optional $columnType a: ${errorClass.getName}"),
        e.getMessage)
      assert(e.getCause.getClass == errorClass, e)
    }
  }

  test("SPARK-60316: a dictionary page that does not hold its entries is rejected") {
    def page(bytes: Seq[Int], size: Int): DictionaryPage =
      new DictionaryPage(BytesInput.from(bytes.map(_.toByte).toArray), size,
        Encoding.PLAIN_DICTIONARY)
    // Without the check, a huge size fails with an OutOfMemoryError when parquet-java allocates
    // the dictionary, before it reads any entry.
    val hugeSize = 0x7FFFFFF0
    Seq(
      ("int32", page(Seq(1, 0, 0, 0), hugeSize), s"Invalid dictionary size: $hugeSize entries " +
        s"of type INT32 need at least ${4L * hugeSize} bytes, but the page has 4"),
      ("binary", page(Seq(1, 0, 0, 0, 'x'), hugeSize), s"Invalid dictionary size: $hugeSize " +
        s"entries of type BINARY need at least ${4L * hugeSize} bytes, but the page has 5"),
      ("boolean", page(Seq(1), hugeSize), s"Invalid dictionary size: $hugeSize entries of type " +
        s"BOOLEAN need at least ${(hugeSize + 7L) / 8} bytes, but the page has 1"),
      ("int64", page(Seq.fill(8)(0), 2),
        "Invalid dictionary size: 2 entries of type INT64 need at least 16 bytes, but the page " +
          "has 8"),
      ("double", page(Seq.fill(8)(0), 2),
        "Invalid dictionary size: 2 entries of type DOUBLE need at least 16 bytes, but the page " +
          "has 8"),
      ("float", page(Seq.fill(4)(0), 2),
        "Invalid dictionary size: 2 entries of type FLOAT need at least 8 bytes, but the page " +
          "has 4"),
      // Without the check, this fails with an ArrayIndexOutOfBoundsException when the third entry
      // is read.
      ("fixed_len_byte_array(4)", page(1 to 8, 3),
        "Invalid dictionary size: 3 entries of type FIXED_LEN_BYTE_ARRAY need at least 12 " +
          "bytes, but the page has 8"),
      ("int32", page(Seq(1, 0, 0, 0), -1), "Invalid dictionary size: -1"),
      // The second entry claims 5 bytes, but only 'c' and 'd' are left. Without the check, the
      // entry reads past the page.
      ("binary", page(Seq(2, 0, 0, 0, 'a', 'b', 5, 0, 0, 0, 'c', 'd'), 2),
        "Invalid dictionary page: entry 1 of 2 has length 5, but the page has 2 bytes left"),
      ("binary", page(Seq(0xFF, 0xFF, 0xFF, 0xFF, 'a'), 1),
        "Invalid dictionary page: entry 0 of 1 has length -1, but the page has 1 bytes left"),
      // The first entry leaves 3 bytes, less than the length of the second entry.
      ("binary", page(Seq(1, 0, 0, 0, 'x', 0, 0, 0), 2),
        "Invalid dictionary page: the length of entry 1 of 2 needs 4 bytes, but the page has 3 " +
          "left")
    ).foreach { case (columnType, dictionaryPage, error) =>
      val e = readCorruptedPage(columnType, Some(dictionaryPage), oneValueWithDictionaryId0, 1,
        Encoding.RLE_DICTIONARY)
      assert(e.getMessage.startsWith(s"could not decode the dictionary for [a] optional " +
        s"$columnType a: $error"), e.getMessage)
      assert(e.getCause.isInstanceOf[ParquetDecodingException], e)
      assert(e.getCause.getMessage == error, e)
    }
  }

  test("SPARK-60316: a dictionary page that holds its entries exactly is read") {
    // Entries of length 0 and 2, then a third that ends at the end of the page.
    val parquetSchema =
      MessageTypeParser.parseMessageType("message root { optional binary a (UTF8); }")
    val ty = parquetSchema.asGroupType().getType("a").asPrimitiveType()
    val cd = new ColumnDescriptor(Array("a"), ty, 0, 1)
    val memPageStore = new MemPageStore(3)
    val pageWriter = memPageStore.getPageWriter(cd)
    pageWriter.writeDictionaryPage(new DictionaryPage(BytesInput.from(
      Array[Byte](0, 0, 0, 0, 2, 0, 0, 0, 'a', 'b', 1, 0, 0, 0, 'c')), 3,
      Encoding.PLAIN_DICTIONARY))
    // Three non-null values: the definition levels (length 2, an RLE run of 3 x 1), then the
    // dictionary ids 2, 1 and 0 (bit width 2, one bit-packed group of 8 values in 2 bytes).
    pageWriter.writePage(BytesInput.from(Array[Byte](2, 0, 0, 0, 3 << 1, 1, 2, 3, 0x06, 0)), 3, 3,
      Statistics.createStats(ty), Encoding.RLE, Encoding.RLE, Encoding.RLE_DICTIONARY)
    checkAnswer(3, parquetSchema, memPageStore,
      Seq(Row("c"), Row("ab"), Row("")), batchSize = 3)
  }

  test("SPARK-59854: an invalid DELTA_BINARY_PACKED header reports the column") {
    // One non-null value. The header has a block of 128 values in 3 mini blocks.
    val e = readCorruptedPage("int32", None,
      Array[Byte](2, 0, 0, 0, 2, 1, 0x80.toByte, 1, 3, 1, 0), 1, Encoding.DELTA_BINARY_PACKED)
    assert(e.getMessage.contains("in col [a] optional int32 a: Invalid DELTA_BINARY_PACKED " +
      "mini block count: 3 (block size in values: 128, the mini block size must be a multiple " +
      "of 8)"), e.getMessage)
    assert(e.getCause.isInstanceOf[ParquetDecodingException], e)
  }

  test("SPARK-59854: a column chunk without values reports the column") {
    val parquetSchema = MessageTypeParser.parseMessageType("message root { optional int32 a; }")
    val ty = parquetSchema.asGroupType().getType("a").asPrimitiveType()
    val memPageStore = new MemPageStore(1)
    // The column has a page writer, so the page store has a page reader for it, but no page.
    memPageStore.getPageWriter(new ColumnDescriptor(Array("a"), ty, 0, 1))
    val recordReader = new VectorizedParquetRecordReader(
      DateTimeUtils.getZoneId("EST"), "CORRECTED", "UTC", "CORRECTED", "UTC", true, 1)
    try {
      recordReader.initialize(parquetSchema, parquetSchema,
        TestParquetRowGroupReader(Seq(TestPageReadStore(memPageStore, Seq(0L)))), 1)
      val e = intercept[IOException](recordReader.nextKeyValue())
      assert(e.getMessage == "totalValueCount == 0 in col [a] optional int32 a")
    } finally {
      recordReader.close()
    }
  }

  truncateTypeTest("primitive type", IntegerType, LongType, IntegerType)

  truncateTypeTest("basic struct",
    readType = StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", StringType),
      StructField("c", BooleanType)
    )),
    requestedType = StructType(Seq(
      StructField("a", LongType),
      StructField("b", StringType)
    )),
    expectedType = StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", StringType)
    ))
  )

  truncateTypeTest("nested struct",
    readType = StructType(Seq(
      StructField("nested", StructType(Seq(
        StructField("x", IntegerType),
        StructField("y", StringType),
        StructField("z", DoubleType)
      ))),
      StructField("extra", BooleanType)
    )),
    requestedType = StructType(Seq(
      StructField("nested", StructType(Seq(
        StructField("x", IntegerType),
        StructField("y", StringType)
      ))),
      StructField("extra", BooleanType)
    )),
    expectedType = StructType(Seq(
      StructField("nested", StructType(Seq(
        StructField("x", IntegerType),
        StructField("y", StringType)
      ))),
      StructField("extra", BooleanType)
    ))
  )

  truncateTypeTest("nested OBJECT preserves requested containers",
    readType = StructType(Seq(
      StructField("nested", StructType(Seq(
        StructField("value", IntegerType, nullable = false),
        StructField("extra", StringType)
      )), nullable = false),
      StructField("extra", BooleanType)
    )),
    requestedType = SqlObjectType(Array(
      StructField("nested", SqlObjectType(Array(
        StructField("value", LongType)
      )))
    )),
    expectedType = SqlObjectType(Array(
      StructField("nested", SqlObjectType(Array(
        StructField("value", IntegerType, nullable = false)
      )), nullable = false)
    ))
  )

  truncateTypeTest("empty structs",
    readType = StructType(Seq.empty),
    requestedType = StructType(Seq.empty),
    expectedType = StructType(Seq.empty)
  )

  truncateTypeTest("simple arrays",
    readType = ArrayType(IntegerType),
    requestedType = ArrayType(LongType),
    expectedType = ArrayType(IntegerType)
  )

  truncateTypeTest("structs in arrays",
    readType = ArrayType(StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", StringType),
      StructField("c", BooleanType)
    ))),
    requestedType = ArrayType(StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", StringType)
    ))),
    expectedType = ArrayType(StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", StringType)
    )))
  )

  truncateTypeTest("nested array, containsNull is preserved",
    readType = ArrayType(ArrayType(IntegerType, containsNull = false)),
    requestedType = ArrayType(ArrayType(IntegerType, containsNull = true)),
    expectedType = ArrayType(ArrayType(IntegerType, containsNull = false))
  )

  truncateTypeTest("map with primitive key/value types",
    readType = MapType(StringType, IntegerType),
    requestedType = MapType(StringType, LongType),
    expectedType = MapType(StringType, IntegerType)
  )

  truncateTypeTest("map with struct values needing truncation",
    readType = MapType(StringType, StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", StringType),
      StructField("c", DoubleType)
    ))),
    requestedType = MapType(StringType, StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", StringType)
    ))),
    expectedType = MapType(StringType, StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", StringType)
    )))
  )

  truncateTypeTest("map with struct keys needing truncation",
    readType = MapType(StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", DoubleType),
      StructField("c", StringType)
    )), IntegerType),
    requestedType = MapType(StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", FloatType)
    )), IntegerType),
    expectedType = MapType(StructType(Seq(
      StructField("a", IntegerType),
      StructField("b", DoubleType)
    )), IntegerType)
  )

  truncateTypeTest("map valueContainsNull is preserved",
    readType = MapType(StringType, IntegerType, valueContainsNull = false),
    requestedType = MapType(StringType, IntegerType, valueContainsNull = true),
    expectedType = MapType(StringType, IntegerType, valueContainsNull = false)
  )

  truncateTypeTest("all complex types",
    readType = StructType(Seq(
      StructField("complexField", ArrayType(MapType(StringType, StructType(Seq(
        StructField("x", IntegerType),
        StructField("y", StringType),
        StructField("z", BooleanType)
      ))))),
      StructField("extraTopLevel", DoubleType)
    )),
    requestedType = StructType(Seq(
      StructField("complexField", ArrayType(MapType(StringType, StructType(Seq(
        StructField("x", IntegerType),
        StructField("y", StringType)
      )))))
    )),
    expectedType = StructType(Seq(
      StructField("complexField", ArrayType(MapType(StringType, StructType(Seq(
        StructField("x", IntegerType),
        StructField("y", StringType)
      )))))
    ))
  )

  truncateTypeTest("struct UDT",
    readType = new StructType()
      .add("_1", LongType)
      .add("_2", IntegerType)
      .add("_3", StringType),
    requestedType = new TestStructUDT(),
    expectedType = new StructType()
      .add("_1", LongType)
      .add("_2", IntegerType)
  )

  test("SPARK-60098: Vectorized reader closes column vectors when missing all struct fields") {
    withTempPath { dir =>
      val data = Seq(
        Tuple1((1, "a")),
        Tuple1((2, null)),
        Tuple1(null)
      )
      spark.createDataFrame(data).coalesce(1).write.parquet(dir.getCanonicalPath)

      Seq(true, false).foreach { offheapEnabled =>
        val readSchema = new StructType().add("_1",
          new StructType()
            .add("_3", IntegerType, nullable = true)
            .add("_4", LongType, nullable = true),
          nullable = true
        )
        val file = TestUtils.listDirectory(dir).head
        val reader = createVectorizedReader(file, readSchema, offheapEnabled)
        try {
          while (reader.nextKeyValue()) {}
        } finally {
          reader.close()
          checkColumnVectorsAreClosed(reader)
        }
      }
    }
  }

  test("SPARK-60098: Vectorized reader closes variant type column vectors") {
    withTempPath { dir =>
      val scalarTypes = Array(IntegerType, StringType)
      val variantBuilder = new VariantBuilder(false)
      scalarTypes.indices.map(_.toString).foreach(variantBuilder.addKey)
      val rows = Seq(
        Row(
          Row(
            variantBuilder.result().getMetadata,
            null,
            Row.fromSeq(Seq[Any](3, "str10").map(Row(null, _)))
          )
        )
      )
      val writeSchema =
        StructType(
          Array(
            StructField(
              "v",
              SparkShreddingUtils.variantShreddingSchema(
                StructType(
                  scalarTypes.zipWithIndex.map { case (t, i) => StructField(i.toString, t) }
                )
              )
            )
          )
        )

      spark
        .createDataFrame(spark.sparkContext.parallelize(rows, numSlices = 1), writeSchema)
        .write
        .parquet(dir.getCanonicalPath)

      Seq(true, false).foreach { offheapEnabled =>
        val readSchema = new StructType().add("v", VariantType, nullable = true)
        val file = TestUtils.listDirectory(dir).head
        val reader = createVectorizedReader(file, readSchema, offheapEnabled)
        try {
          while (reader.nextKeyValue()) {}
        } finally {
          reader.close()
          checkColumnVectorsAreClosed(reader)
        }
      }
    }
  }

  test("SPARK-61460: Vectorized reader resets the levels of a NullType field for each batch") {
    withTempPath { dir =>
      val schema = new StructType().add("c",
        ArrayType(new StructType().add("n", NullType).add("a", IntegerType)))
      val rows = (0 until 3).map(i => Row(Seq(Row(null, i))))
      spark.createDataFrame(spark.sparkContext.parallelize(rows, numSlices = 1), schema)
        .write.parquet(dir.getCanonicalPath)

      withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_BATCH_SIZE.key -> "1") {
        val file = TestUtils.listDirectory(dir).head
        val reader = createVectorizedReader(file, schema, offheapEnabled = false)
        try {
          var numBatches = 0
          while (reader.nextKeyValue()) {
            // The i-th batch has one row, whose `c` is `[{null, i}]`.
            val batch = reader.resultBatch()
            assert(batch.numRows == 1)
            val c = batch.column(0).getArray(0)
            assert(c.numElements == 1)
            val element = c.getStruct(0, 2)
            assert(element.isNullAt(0))
            assert(element.getInt(1) == numBatches)

            // `n` is not the last field, so the struct does not share and reset its levels.
            val n = ParquetTestAccess.columnVectors(reader).head
              .asInstanceOf[ParquetColumnVector].getLeaves.get(0)
            assert(n.getValueVector.dataType == NullType)
            assert(n.getRepetitionLevelVector.getElementsAppended == 1)
            assert(n.getDefinitionLevelVector.getElementsAppended == 1)
            numBatches += 1
          }
          assert(numBatches == 3)
        } finally {
          reader.close()
        }
      }
    }
  }

  private def truncateTypeTest(
    testName: String,
    readType: DataType,
    requestedType: DataType,
    expectedType: DataType
  ): Unit = {
    test(s"truncateType - $testName") {
      val result = VectorizedParquetRecordReader.truncateType(readType, requestedType)
      assert(result === expectedType)
    }
  }

  private def testPrimitiveString(
      firstRowIndexesOpt: Option[Seq[Long]],
      rangesOpt: Option[Seq[(Long, Long)]],
      pageSizes: Seq[Int],
      expectedValues: Seq[String],
      batchSize: Int,
      inputValues: Seq[String] = VALUES,
      dictionaryEnabled: Boolean = false): Unit = {
    assert(pageSizes.sum == inputValues.length)
    firstRowIndexesOpt.foreach(a => assert(pageSizes.length == a.length))

    val isRequiredStr = if (!expectedValues.contains(null)) "required" else "optional"
    val parquetSchema: MessageType = MessageTypeParser.parseMessageType(
      s"""message root {
         | $isRequiredStr binary a(UTF8);
         |}
         |""".stripMargin
    )
    val maxDef = if (inputValues.contains(null)) 1 else 0
    val ty = parquetSchema.asGroupType().getType("a").asPrimitiveType()
    val cd = new ColumnDescriptor(Seq("a").toArray, ty, 0, maxDef)
    val repetitionLevels = createArray(inputValues.length, 0)
    val definitionLevels = inputValues.map(v => if (v == null) 0 else maxDef)

    val memPageStore = new MemPageStore(expectedValues.length)

    var i = 0
    val pageFirstRowIndexes = ArrayBuffer.empty[Long]
    pageSizes.foreach { size =>
      pageFirstRowIndexes += i
      writeDataPage(parquetSchema, cd, memPageStore,
        repetitionLevels.slice(i, i + size).toImmutableArraySeq,
        definitionLevels.slice(i, i + size), inputValues.slice(i, i + size), maxDef,
        dictionaryEnabled)
      i += size
    }

    checkAnswer(expectedValues.length, parquetSchema,
      TestPageReadStore(memPageStore, firstRowIndexesOpt.getOrElse(pageFirstRowIndexes).toSeq,
        rangesOpt), expectedValues.map(i => Row(i)), batchSize)
  }

  private def testNestedStringArrayOneLevel(
      firstRowIndexesOpt: Option[Seq[Long]],
      rangesOpt: Option[Seq[(Long, Long)]],
      pageSizes: Seq[Int],
      expected: Seq[Seq[String]],
      rls: Seq[Int],
      dls: Seq[Int],
      values: Seq[String] = VALUES,
      batchSize: Int,
      dictionaryEnabled: Boolean = false): Unit = {
    assert(pageSizes.sum == rls.length && rls.length == dls.length)
    firstRowIndexesOpt.foreach(a => assert(pageSizes.length == a.length))

    val parquetSchema = MessageTypeParser.parseMessageType(
      s"""message root {
         |  optional group _1 (LIST) {
         |    repeated group list {
         |      optional binary a(UTF8);
         |    }
         |  }
         |}
         |""".stripMargin
    )

    val maxRepLevel = 1
    val maxDefLevel = 3
    val ty = parquetSchema.getType("_1", "list", "a").asPrimitiveType()
    val cd = new ColumnDescriptor(Seq("_1", "list", "a").toArray, ty, maxRepLevel, maxDefLevel)

    var i = 0
    var numRows = 0
    val memPageStore = new MemPageStore(expected.length)
    val pageFirstRowIndexes = ArrayBuffer.empty[Long]
    pageSizes.foreach { size =>
      pageFirstRowIndexes += numRows
      numRows += rls.slice(i, i + size).count(_ == 0)
      writeDataPage(parquetSchema, cd, memPageStore, rls.slice(i, i + size),
        dls.slice(i, i + size), values.slice(i, i + size), maxDefLevel, dictionaryEnabled)
      i += size
    }

    checkAnswer(expected.length, parquetSchema,
      TestPageReadStore(memPageStore, firstRowIndexesOpt.getOrElse(pageFirstRowIndexes).toSeq,
        rangesOpt), expected.map(i => Row(i)), batchSize)
  }

  /**
   * Write a single data page using repetition levels, definition levels and values provided.
   * `schema` must have `columnDesc` as its only column.
   *
   * Note that this requires `repetitionLevels`, `definitionLevels` and `values` to have the same
   * number of elements. For null values, the corresponding slots in `values` will be skipped.
   */
  private def writeDataPage(
      schema: MessageType,
      columnDesc: ColumnDescriptor,
      pageWriteStore: PageWriteStore,
      repetitionLevels: Seq[Int],
      definitionLevels: Seq[Int],
      values: Seq[Any],
      maxDefinitionLevel: Int,
      dictionaryEnabled: Boolean = false): Unit = {
    // The store builds its writer from `schema`, not from `columnDesc`.
    val schemaColumns = schema.getColumns
    assert(schemaColumns.size == 1 && schemaColumns.get(0) == columnDesc &&
      schemaColumns.get(0).getMaxRepetitionLevel == columnDesc.getMaxRepetitionLevel &&
      schemaColumns.get(0).getMaxDefinitionLevel == columnDesc.getMaxDefinitionLevel,
      s"$columnDesc must be the only column of $schema, with the same levels")
    val columnWriterStore = new ColumnWriteStoreV1(schema, pageWriteStore,
      ParquetProperties.builder()
          .withPageSize(4096)
          .withDictionaryEncoding(dictionaryEnabled)
          .build())
    val columnWriter = columnWriterStore.getColumnWriter(columnDesc)

    repetitionLevels.zip(definitionLevels).zipWithIndex.foreach { case ((rl, dl), i) =>
      if (dl < maxDefinitionLevel) {
        columnWriter.writeNull(rl, dl)
      } else {
        columnDesc.getPrimitiveType.getPrimitiveTypeName match {
          case PrimitiveTypeName.INT32 =>
            columnWriter.write(values(i).asInstanceOf[Int], rl, dl)
          case PrimitiveTypeName.INT64 =>
            columnWriter.write(values(i).asInstanceOf[Long], rl, dl)
          case PrimitiveTypeName.BOOLEAN =>
            columnWriter.write(values(i).asInstanceOf[Boolean], rl, dl)
          case PrimitiveTypeName.FLOAT =>
            columnWriter.write(values(i).asInstanceOf[Float], rl, dl)
          case PrimitiveTypeName.DOUBLE =>
            columnWriter.write(values(i).asInstanceOf[Double], rl, dl)
          case PrimitiveTypeName.BINARY =>
            columnWriter.write(Binary.fromString(values(i).asInstanceOf[String]), rl, dl)
          case _ =>
            throw new IllegalStateException(s"Unexpected type: " +
                s"${columnDesc.getPrimitiveType.getPrimitiveTypeName}")
        }
      }
      columnWriterStore.endRecord()
    }
    columnWriterStore.flush()
  }

  /**
   * The file schema and the element column of an optional array column `_1`, whose elements are
   * of the Parquet primitive type `elementType`, annotated with `logicalType` if given.
   */
  private def arraySchema(
      elementType: String,
      logicalType: Option[String] = None): (MessageType, ColumnDescriptor) = {
    val annotation = logicalType.map(t => s" ($t)").getOrElse("")
    val parquetSchema = MessageTypeParser.parseMessageType(
      s"""message root {
         |  optional group _1 (LIST) {
         |    repeated group list {
         |      optional $elementType a$annotation;
         |    }
         |  }
         |}
         |""".stripMargin)
    val ty = parquetSchema.getType("_1", "list", "a").asPrimitiveType()
    (parquetSchema, new ColumnDescriptor(Array("_1", "list", "a"), ty, 1, 3))
  }

  /** A data page given as its repetition levels, definition levels and values. */
  private case class EncodedPage(
      repetitionLevels: Seq[Int],
      definitionLevels: Seq[Int],
      values: Seq[Any],
      dictionaryEncoded: Boolean)

  /**
   * Returns a row group with a single column chunk made of `pages`, in order, each PLAIN or
   * dictionary encoded. Each dictionary-encoded `writeDataPage` call writes its own dictionary
   * page, and a `MemPageStore` allows only one per column, so each page is written to its own
   * store and the data pages are then combined behind a single dictionary page. The
   * dictionary pages are written separately, so they must have the same distinct values in the
   * same order of first appearance for their dictionaries to match. `rowIndexRanges` are the row
   * ranges to read, as returned by column index filtering.
   */
  private def writeMixedEncodingPages(
      schema: MessageType,
      columnDesc: ColumnDescriptor,
      maxDefinitionLevel: Int,
      pages: Seq[EncodedPage],
      rowIndexRanges: Option[Seq[(Long, Long)]] = None): PageReadStore = {
    import scala.jdk.CollectionConverters._

    val written = pages.map { page =>
      val store = new MemPageStore(page.repetitionLevels.count(_ == 0))
      writeDataPage(schema, columnDesc, store, page.repetitionLevels, page.definitionLevels,
        page.values, maxDefinitionLevel, page.dictionaryEncoded)
      val reader = store.getPageReader(columnDesc)
      val dictionary = Option(reader.readDictionaryPage())
      val dataPage = reader.readPage().asInstanceOf[DataPageV1]
      assert(dataPage.getValueEncoding.usesDictionary == page.dictionaryEncoded,
        s"the page was written with ${dataPage.getValueEncoding}")
      (dictionary, dataPage)
    }
    val dictionaries = written.flatMap(_._1).map { d =>
      (d.getBytes.toInputStream.readAllBytes().toSeq, d.getDictionarySize, d.getEncoding)
    }.distinct
    assert(dictionaries.length <= 1, "the dictionary pages have different dictionaries")
    val dictionary = dictionaries.headOption.map { case (bytes, size, encoding) =>
      new DictionaryPage(BytesInput.from(bytes.toArray), size, encoding)
    }.orNull

    val numRows = pages.map(_.repetitionLevels.count(_ == 0))
    val numValues = pages.map(_.repetitionLevels.length).sum
    val chunk = new PageReadStore {
      override def getPageReader(descriptor: ColumnDescriptor): PageReader =
        new MemPageReader(numValues, written.map(_._2: DataPage).iterator.asJava, dictionary)
      // With row ranges, the row count is the number of rows to read, as with column index
      // filtering.
      override def getRowCount: Long =
        rowIndexRanges.map(_.map { case (start, end) => end - start + 1 }.sum)
          .getOrElse(numRows.sum.toLong)
    }
    TestPageReadStore(chunk, numRows.scanLeft(0L)(_ + _).init, rowIndexRanges)
  }

  /**
   * Reads a row group of the optional column `a` of type `columnType`, with an optional
   * dictionary page and one data page of `valueCount` values, and returns the error of reading
   * it with the vectorized reader.
   */
  private def readCorruptedPage(
      columnType: String,
      dictionaryPage: Option[DictionaryPage],
      data: Array[Byte],
      valueCount: Int,
      valuesEncoding: Encoding): ParquetDecodingException = {
    val parquetSchema =
      MessageTypeParser.parseMessageType(s"message root { optional $columnType a; }")
    val ty = parquetSchema.asGroupType().getType("a").asPrimitiveType()
    val cd = new ColumnDescriptor(Array("a"), ty, 0, 1)
    val memPageStore = new MemPageStore(valueCount)
    val pageWriter = memPageStore.getPageWriter(cd)
    dictionaryPage.foreach(pageWriter.writeDictionaryPage)
    pageWriter.writePage(BytesInput.from(data), valueCount, valueCount,
      Statistics.createStats(ty), Encoding.RLE, Encoding.RLE, valuesEncoding)
    val recordReader = new VectorizedParquetRecordReader(
      DateTimeUtils.getZoneId("EST"), "CORRECTED", "UTC", "CORRECTED", "UTC", true, valueCount)
    try {
      recordReader.initialize(parquetSchema, parquetSchema,
        TestParquetRowGroupReader(Seq(TestPageReadStore(memPageStore, Seq(0L)))), valueCount)
      intercept[ParquetDecodingException](recordReader.nextKeyValue())
    } finally {
      recordReader.close()
    }
  }

  private def checkAnswer(
      totalRowCount: Int,
      fileSchema: MessageType,
      readStore: PageReadStore,
      expected: Seq[Row],
      batchSize: Int): Unit = {
    checkAnswer(totalRowCount, fileSchema, readStore, expected, batchSize, useOffHeap = true)
  }

  private def checkAnswer(
      totalRowCount: Int,
      fileSchema: MessageType,
      readStore: PageReadStore,
      expected: Seq[Row],
      batchSize: Int,
      useOffHeap: Boolean): Unit = {
    import scala.jdk.CollectionConverters._

    val recordReader = new VectorizedParquetRecordReader(
      DateTimeUtils.getZoneId("EST"),
      "CORRECTED",
      "UTC",
      "CORRECTED",
      "UTC",
      useOffHeap,
      batchSize)
    recordReader.initialize(fileSchema, fileSchema,
      TestParquetRowGroupReader(Seq(readStore)), totalRowCount)

    // convert both actual and expected rows into collections
    val schema = recordReader.sparkSchema
    val expectedRowIt = ColumnVectorUtils.toBatch(
      schema, MemoryMode.ON_HEAP, expected.iterator.asJava).rowIterator()

    val rowOrdering = RowOrdering.createNaturalAscendingOrdering(schema.map(_.dataType))
    var i = 0
    while (expectedRowIt.hasNext && recordReader.nextKeyValue()) {
      val expectedRow = expectedRowIt.next()
      val actualRow = recordReader.getCurrentValue.asInstanceOf[InternalRow]
      assert(rowOrdering.compare(expectedRow, actualRow) == 0, {
        val expectedRowStr = toDebugString(schema, expectedRow)
        val actualRowStr = toDebugString(schema, actualRow)
        s"at index $i, expected row: $expectedRowStr doesn't match actual row: $actualRowStr"
      })
      i += 1
    }
    assert(!expectedRowIt.hasNext, s"the reader returned only $i of ${expected.length} rows")
    assert(!recordReader.nextKeyValue(), s"the reader returned more than ${expected.length} rows")

    // SPARK-60098: Verify correct closure.
    recordReader.close()
    checkColumnVectorsAreClosed(recordReader)
  }

  private def toDebugString(schema: StructType, row: InternalRow): String = {
    if (row == null) "null"
    else {
      val fieldStrings = schema.fields.zipWithIndex.map { case (f, i) =>
        f.dataType match {
          case IntegerType =>
            row.getInt(i).toString
          case StringType =>
            val utf8Str = row.getUTF8String(i)
            if (utf8Str == null) "null"
            else utf8Str.toString
          case ArrayType(_, _) =>
            val elements = row.getArray(i)
            if (elements == null) "null"
            else elements.array.mkString("[", ", ", "]")
          case _ =>
            throw new IllegalArgumentException(s"Unsupported data type: ${f.dataType}")
        }
      }
      fieldStrings.mkString(", ")
    }
  }

  private def createVectorizedReader(
      file: String,
      readSchema: StructType,
      offheapEnabled: Boolean): VectorizedParquetRecordReader = {
    val conf = spark.sessionState.conf
    val hadoopConf = spark.sessionState.newHadoopConf()
    hadoopConf.set(ParquetInputFormat.READ_SUPPORT_CLASS, classOf[ParquetReadSupport].getName)
    hadoopConf.set(ParquetReadSupport.SPARK_ROW_REQUESTED_SCHEMA, readSchema.json)
    Seq(
      SQLConf.CASE_SENSITIVE,
      SQLConf.PARQUET_BINARY_AS_STRING,
      SQLConf.PARQUET_INT96_AS_TIMESTAMP,
      SQLConf.PARQUET_INFER_TIMESTAMP_NTZ_ENABLED,
      SQLConf.LEGACY_PARQUET_NANOS_AS_LONG
    ).foreach { entry =>
      hadoopConf.set(entry.key, conf.getConfString(entry.key))
    }

    val split = new FileSplit(new Path(file), 0, new File(file).length(), Array.empty[String])
    val context = new TaskAttemptContextImpl(hadoopConf, new TaskAttemptID())
    val reader = new VectorizedParquetRecordReader(
      offheapEnabled,
      conf.parquetVectorizedReaderBatchSize
    )

    try {
      reader.enableReturningBatches()
      reader.initialize(split, context)
    } catch {
      case NonFatal(e) =>
        reader.close()
        throw e
    }

    reader
  }

  private def checkColumnVectorsAreClosed(reader: VectorizedParquetRecordReader): Unit = {
    val columnVectors = ParquetTestAccess.columnVectors(reader)
    if (columnVectors != null) {
      columnVectors.foreach(v => checkIsClosed(v.asInstanceOf[ParquetColumnVector]))
    }
  }

  private def checkIsClosed(parquetColumnVector: ParquetColumnVector): Unit = {
    val vector = parquetColumnVector.getValueVector
    assert(vector.isFree)

    val definitionsVector = parquetColumnVector.getDefinitionLevelVector
    if (definitionsVector != null) {
      assert(definitionsVector.isFree)
    }

    val repetitionsVector = parquetColumnVector.getRepetitionLevelVector
    if (repetitionsVector != null) {
      assert(repetitionsVector.isFree)
    }

    parquetColumnVector.getChildren.forEach(checkIsClosed)
  }

  case class TestParquetRowGroupReader(groups: Seq[PageReadStore]) extends ParquetRowGroupReader {
    private var index: Int = 0

    override def readNextRowGroup(): PageReadStore = {
      if (index == groups.length) {
        null
      } else {
        val res = groups(index)
        index += 1
        res
      }
    }

    override def close(): Unit = {}
  }

  private case class TestPageReadStore(
      wrapped: PageReadStore,
      firstRowIndexes: Seq[Long],
      rowIndexRangesOpt: Option[Seq[(Long, Long)]] = None) extends PageReadStore {

    override def getPageReader(descriptor: ColumnDescriptor): PageReader = {
      val originalReader = wrapped.getPageReader(descriptor)
      TestPageReader(originalReader, firstRowIndexes)
    }

    override def getRowCount: Long = wrapped.getRowCount

    override def getRowIndexes: Optional[PrimitiveIterator.OfLong] = {
      rowIndexRangesOpt.map { ranges =>
        Optional.of(new PrimitiveIterator.OfLong {
          private var currentRangeIdx: Int = 0
          private var currentRowIdx: Long = -1

          override def nextLong(): Long = {
            if (!hasNext) throw new NoSuchElementException("No more element")
            val res = currentRowIdx
            currentRowIdx += 1
            res
          }

          override def hasNext: Boolean = {
            while (currentRangeIdx < ranges.length) {
              if (currentRowIdx > ranges(currentRangeIdx)._2) {
                // we've exhausted the current range - move to the next range
                currentRangeIdx += 1
                currentRowIdx = -1
              } else {
                if (currentRowIdx == -1) {
                  currentRowIdx = ranges(currentRangeIdx)._1
                }
                return true
              }
            }
            false
          }
        })
      }.getOrElse(Optional.empty())
    }
  }

  private case class TestPageReader(
      wrapped: PageReader,
      firstRowIndexes: Seq[Long]) extends PageReader {
    private var index = 0

    override def readDictionaryPage(): DictionaryPage = wrapped.readDictionaryPage()
    override def getTotalValueCount: Long = wrapped.getTotalValueCount
    override def readPage(): DataPage = {
      val wrappedPage = try {
        wrapped.readPage()
      } catch {
        case _: ParquetDecodingException =>
          null
      }
      if (wrappedPage == null) {
        wrappedPage
      } else {
        val res = new TestDataPage(wrappedPage, firstRowIndexes(index))
        index += 1
        res
      }
    }
  }
}

@SQLUserDefinedType(udt = classOf[TestStructUDT])
case class TestStruct(a: Integer, b: java.lang.Long)

class TestStructUDT extends UserDefinedType[TestStruct] {
  override def sqlType: DataType = new StructType()
    .add("_1", IntegerType)
    .add("_2", LongType)

  override def serialize(n: TestStruct): Any = {
    val row = new SpecificInternalRow(sqlType.asInstanceOf[StructType].map(_.dataType))
    if (n.a == null) row.setNullAt(0) else row.setInt(0, n.a)
    if (n.b == null) row.setNullAt(1) else row.setLong(1, n.b)
    row
  }

  override def userClass: Class[TestStruct] = classOf[TestStruct]

  override def deserialize(datum: Any): TestStruct = {
    datum match {
      case row: InternalRow => TestStruct(
        if (row.isNullAt(0)) null else row.getInt(0),
        if (row.isNullAt(1)) null else row.getLong(1))
    }
  }
}
