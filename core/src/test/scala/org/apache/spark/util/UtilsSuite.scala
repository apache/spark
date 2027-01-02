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

package org.apache.spark.util

import java.io._
import java.lang.management.ThreadInfo
import java.lang.reflect.Field
import java.net.{BindException, ServerSocket, URI}
import java.nio.{ByteBuffer, ByteOrder}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, FileSystems}
import java.nio.file.attribute.{PosixFilePermission, PosixFilePermissions}
import java.text.DecimalFormatSymbols
import java.util.Locale
import java.util.concurrent.{CyclicBarrier, TimeUnit}
import java.util.zip.{GZIPOutputStream, ZipEntry, ZipOutputStream}

import scala.collection.mutable.ListBuffer
import scala.util.{Random, Try}

import org.apache.commons.math3.stat.inference.ChiSquareTest
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.fs.audit.CommonAuditContext.currentAuditContext
import org.apache.hadoop.ipc.{CallerContext => HadoopCallerContext}
import org.apache.logging.log4j.Level
import org.apache.logging.log4j.core.LogEvent
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.mockito.Mockito.when
import org.scalatest.time.SpanSugar._
import org.scalatestplus.mockito.MockitoSugar.mock

import org.apache.spark.{SparkConf, SparkEnv, SparkException, SparkFunSuite, TaskContext}
import org.apache.spark.executor.Executor
import org.apache.spark.internal.config._
import org.apache.spark.internal.config.Tests.IS_TESTING
import org.apache.spark.launcher.SparkLauncher
import org.apache.spark.memory.SparkOutOfMemoryError
import org.apache.spark.network.util.ByteUnit
import org.apache.spark.scheduler.SparkListener
import org.apache.spark.util.collection.Utils.createArray
import org.apache.spark.util.io.ChunkedByteBufferInputStream

class UtilsSuite extends SparkFunSuite with ResetSystemProperties {

  test("timeConversion") {
    // Test -1
    assert(Utils.timeStringAsSeconds("-1") === -1)

    // Test zero
    assert(Utils.timeStringAsSeconds("0") === 0)

    assert(Utils.timeStringAsSeconds("1") === 1)
    assert(Utils.timeStringAsSeconds("1s") === 1)
    assert(Utils.timeStringAsSeconds("1000ms") === 1)
    assert(Utils.timeStringAsSeconds("1000000us") === 1)
    assert(Utils.timeStringAsSeconds("1m") === TimeUnit.MINUTES.toSeconds(1))
    assert(Utils.timeStringAsSeconds("1min") === TimeUnit.MINUTES.toSeconds(1))
    assert(Utils.timeStringAsSeconds("1h") === TimeUnit.HOURS.toSeconds(1))
    assert(Utils.timeStringAsSeconds("1d") === TimeUnit.DAYS.toSeconds(1))

    assert(Utils.timeStringAsMs("1") === 1)
    assert(Utils.timeStringAsMs("1ms") === 1)
    assert(Utils.timeStringAsMs("1000us") === 1)
    assert(Utils.timeStringAsMs("1s") === TimeUnit.SECONDS.toMillis(1))
    assert(Utils.timeStringAsMs("1m") === TimeUnit.MINUTES.toMillis(1))
    assert(Utils.timeStringAsMs("1min") === TimeUnit.MINUTES.toMillis(1))
    assert(Utils.timeStringAsMs("1h") === TimeUnit.HOURS.toMillis(1))
    assert(Utils.timeStringAsMs("1d") === TimeUnit.DAYS.toMillis(1))

    // Test invalid strings
    intercept[NumberFormatException] {
      Utils.timeStringAsMs("600l")
    }

    intercept[NumberFormatException] {
      Utils.timeStringAsMs("This breaks 600s")
    }

    intercept[NumberFormatException] {
      Utils.timeStringAsMs("This breaks 600ds")
    }

    intercept[NumberFormatException] {
      Utils.timeStringAsMs("600s This breaks")
    }

    intercept[NumberFormatException] {
      Utils.timeStringAsMs("This 123s breaks")
    }
  }

  test("Test byteString conversion") {
    // Test zero
    assert(Utils.byteStringAsBytes("0") === 0)

    assert(Utils.byteStringAsGb("1") === 1)
    assert(Utils.byteStringAsGb("1g") === 1)
    assert(Utils.byteStringAsGb("1023m") === 0)
    assert(Utils.byteStringAsGb("1024m") === 1)
    assert(Utils.byteStringAsGb("1048575k") === 0)
    assert(Utils.byteStringAsGb("1048576k") === 1)
    assert(Utils.byteStringAsGb("1k") === 0)
    assert(Utils.byteStringAsGb("1t") === ByteUnit.TiB.toGiB(1))
    assert(Utils.byteStringAsGb("1p") === ByteUnit.PiB.toGiB(1))

    assert(Utils.byteStringAsMb("1") === 1)
    assert(Utils.byteStringAsMb("1m") === 1)
    assert(Utils.byteStringAsMb("1048575b") === 0)
    assert(Utils.byteStringAsMb("1048576b") === 1)
    assert(Utils.byteStringAsMb("1023k") === 0)
    assert(Utils.byteStringAsMb("1024k") === 1)
    assert(Utils.byteStringAsMb("3645k") === 3)
    assert(Utils.byteStringAsMb("1024gb") === 1048576)
    assert(Utils.byteStringAsMb("1g") === ByteUnit.GiB.toMiB(1))
    assert(Utils.byteStringAsMb("1t") === ByteUnit.TiB.toMiB(1))
    assert(Utils.byteStringAsMb("1p") === ByteUnit.PiB.toMiB(1))

    assert(Utils.byteStringAsKb("1") === 1)
    assert(Utils.byteStringAsKb("1k") === 1)
    assert(Utils.byteStringAsKb("1m") === ByteUnit.MiB.toKiB(1))
    assert(Utils.byteStringAsKb("1g") === ByteUnit.GiB.toKiB(1))
    assert(Utils.byteStringAsKb("1t") === ByteUnit.TiB.toKiB(1))
    assert(Utils.byteStringAsKb("1p") === ByteUnit.PiB.toKiB(1))

    assert(Utils.byteStringAsBytes("1") === 1)
    assert(Utils.byteStringAsBytes("1k") === ByteUnit.KiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1Ki") === ByteUnit.KiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1KB") === ByteUnit.KiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1KiB") === ByteUnit.KiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1m") === ByteUnit.MiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1Mi") === ByteUnit.MiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1Mb") === ByteUnit.MiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1MiB") === ByteUnit.MiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1g") === ByteUnit.GiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1GI") === ByteUnit.GiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1gb") === ByteUnit.GiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1giB") === ByteUnit.GiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1t") === ByteUnit.TiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1Ti") === ByteUnit.TiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1tb") === ByteUnit.TiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1Tib") === ByteUnit.TiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1p") === ByteUnit.PiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1pi") === ByteUnit.PiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1pb") === ByteUnit.PiB.toBytes(1))
    assert(Utils.byteStringAsBytes("1pib") === ByteUnit.PiB.toBytes(1))

    // Overflow handling, 1073741824p exceeds Long.MAX_VALUE if converted straight to Bytes
    // This demonstrates that we can have e.g 1024^3 PiB without overflowing.
    assert(Utils.byteStringAsGb("1073741824p") === ByteUnit.PiB.toGiB(1073741824))
    assert(Utils.byteStringAsMb("1073741824p") === ByteUnit.PiB.toMiB(1073741824))

    // Run this to confirm it doesn't throw an exception
    assert(Utils.byteStringAsBytes("9223372036854775807") === 9223372036854775807L)
    assert(ByteUnit.PiB.toPiB(9223372036854775807L) === 9223372036854775807L)

    // Test overflow exception
    intercept[IllegalArgumentException] {
      // This value exceeds Long.MAX when converted to bytes
      Utils.byteStringAsBytes("9223372036854775808")
    }

    // Test overflow exception
    intercept[IllegalArgumentException] {
      // This value exceeds Long.MAX when converted to TiB
      ByteUnit.PiB.toTiB(9223372036854775807L)
    }

    // Test fractional string
    intercept[NumberFormatException] {
      Utils.byteStringAsMb("0.064")
    }

    // Test fractional string
    intercept[NumberFormatException] {
      Utils.byteStringAsMb("0.064m")
    }

    // Test invalid strings
    intercept[NumberFormatException] {
      Utils.byteStringAsBytes("500ub")
    }

    // Test invalid strings
    intercept[NumberFormatException] {
      Utils.byteStringAsBytes("This breaks 600b")
    }

    intercept[NumberFormatException] {
      Utils.byteStringAsBytes("This breaks 600")
    }

    intercept[NumberFormatException] {
      Utils.byteStringAsBytes("600gb This breaks")
    }

    intercept[NumberFormatException] {
      Utils.byteStringAsBytes("This 123mb breaks")
    }
  }

  test("bytesToString") {
    assert(Utils.bytesToString(10) === "10.0 B")
    assert(Utils.bytesToString(1500) === "1500.0 B")
    assert(Utils.bytesToString(2000000) === "1953.1 KiB")
    assert(Utils.bytesToString(2097152) === "2.0 MiB")
    assert(Utils.bytesToString(2306867) === "2.2 MiB")
    assert(Utils.bytesToString(5368709120L) === "5.0 GiB")
    assert(Utils.bytesToString(5L * (1L << 40)) === "5.0 TiB")
    assert(Utils.bytesToString(5L * (1L << 50)) === "5.0 PiB")
    assert(Utils.bytesToString(5L * (1L << 60)) === "5.0 EiB")
    assert(Utils.bytesToString(BigInt(1L << 11) * (1L << 60)) === "2.36E+21 B")
  }

  test("copyStream") {
    // input array initialization
    val bytes = Array.ofDim[Byte](9000)
    Random.nextBytes(bytes)

    val os = new ByteArrayOutputStream()
    Utils.copyStream(new ByteArrayInputStream(bytes), os)

    assert(os.toByteArray.toList.equals(bytes.toList))
  }

  test("copyStreamUpTo") {
    // input array initialization
    val bytes = Array.ofDim[Byte](1200)
    Random.nextBytes(bytes)

    val limit = 1000
    // testing for inputLength less than, equal to and greater than limit
    (limit - 2 to limit + 2).foreach { inputLength =>
      val in = new ByteArrayInputStream(bytes.take(inputLength))
      val mergedStream = Utils.copyStreamUpTo(in, limit)
      try {
        // Get a handle on the buffered data, to make sure memory gets freed once we read past the
        // end of it. Need to use reflection to get handle on inner structures for this check
        val byteBufferInputStream = mergedStream match {
          case stream: ChunkedByteBufferInputStream =>
            assert(inputLength < limit)
            stream
          case _ =>
            assert(inputLength >= limit)
            val sequenceStream = mergedStream.asInstanceOf[SequenceInputStream]
            val fieldValue = getFieldValue(sequenceStream, "in")
            assert(fieldValue.isInstanceOf[ChunkedByteBufferInputStream])
            fieldValue.asInstanceOf[ChunkedByteBufferInputStream]
        }
        (0 until inputLength).foreach { idx =>
          assert(bytes(idx) === mergedStream.read().asInstanceOf[Byte])
          if (idx == limit) {
            assert(byteBufferInputStream.chunkedByteBuffer === null)
          }
        }
        assert(mergedStream.read() === -1)
        assert(byteBufferInputStream.chunkedByteBuffer === null)
      } finally {
        Utils.closeQuietly(mergedStream)
        Utils.closeQuietly(in)
      }
    }
  }

  private def getFieldValue(obj: AnyRef, fieldName: String): Any = {
    val field: Field = obj.getClass().getDeclaredField(fieldName)
    if (field.canAccess(obj)) {
      field.get(obj)
    } else {
      field.setAccessible(true)
      val result = field.get(obj)
      field.setAccessible(false)
      result
    }
  }

  test("memoryStringToMb") {
    assert(Utils.memoryStringToMb("1") === 0)
    assert(Utils.memoryStringToMb("1048575") === 0)
    assert(Utils.memoryStringToMb("3145728") === 3)

    assert(Utils.memoryStringToMb("1024k") === 1)
    assert(Utils.memoryStringToMb("5000k") === 4)
    assert(Utils.memoryStringToMb("4024k") === Utils.memoryStringToMb("4024K"))

    assert(Utils.memoryStringToMb("1024m") === 1024)
    assert(Utils.memoryStringToMb("5000m") === 5000)
    assert(Utils.memoryStringToMb("4024m") === Utils.memoryStringToMb("4024M"))

    assert(Utils.memoryStringToMb("2g") === 2048)
    assert(Utils.memoryStringToMb("3g") === Utils.memoryStringToMb("3G"))

    assert(Utils.memoryStringToMb("2t") === 2097152)
    assert(Utils.memoryStringToMb("3t") === Utils.memoryStringToMb("3T"))
  }

  test("splitCommandString") {
    assert(Utils.splitCommandString("") === Seq())
    assert(Utils.splitCommandString("a") === Seq("a"))
    assert(Utils.splitCommandString("aaa") === Seq("aaa"))
    assert(Utils.splitCommandString("a b c") === Seq("a", "b", "c"))
    assert(Utils.splitCommandString("  a   b\t c ") === Seq("a", "b", "c"))
    assert(Utils.splitCommandString("a 'b c'") === Seq("a", "b c"))
    assert(Utils.splitCommandString("a 'b c' d") === Seq("a", "b c", "d"))
    assert(Utils.splitCommandString("'b c'") === Seq("b c"))
    assert(Utils.splitCommandString("a \"b c\"") === Seq("a", "b c"))
    assert(Utils.splitCommandString("a \"b c\" d") === Seq("a", "b c", "d"))
    assert(Utils.splitCommandString("\"b c\"") === Seq("b c"))
    assert(Utils.splitCommandString("a 'b\" c' \"d' e\"") === Seq("a", "b\" c", "d' e"))
    assert(Utils.splitCommandString("a\t'b\nc'\nd") === Seq("a", "b\nc", "d"))
    assert(Utils.splitCommandString("a \"b\\\\c\"") === Seq("a", "b\\c"))
    assert(Utils.splitCommandString("a \"b\\\"c\"") === Seq("a", "b\"c"))
    assert(Utils.splitCommandString("a 'b\\\"c'") === Seq("a", "b\\\"c"))
    assert(Utils.splitCommandString("'a'b") === Seq("ab"))
    assert(Utils.splitCommandString("'a''b'") === Seq("ab"))
    assert(Utils.splitCommandString("\"a\"b") === Seq("ab"))
    assert(Utils.splitCommandString("\"a\"\"b\"") === Seq("ab"))
    assert(Utils.splitCommandString("''") === Seq(""))
    assert(Utils.splitCommandString("\"\"") === Seq(""))
  }

  test("string formatting of time durations") {
    val second = 1000
    val minute = second * 60
    val hour = minute * 60
    def str: (Long) => String = Utils.msDurationToString(_)

    val sep = new DecimalFormatSymbols(Locale.US).getDecimalSeparator

    assert(str(123) === "123 ms")
    assert(str(second) === "1" + sep + "0 s")
    assert(str(second + 462) === "1" + sep + "5 s")
    assert(str(hour) === "1" + sep + "00 h")
    assert(str(minute) === "1" + sep + "0 m")
    assert(str(minute + 4 * second + 34) === "1" + sep + "1 m")
    assert(str(10 * hour + minute + 4 * second) === "10" + sep + "02 h")
    assert(str(10 * hour + 59 * minute + 59 * second + 999) === "11" + sep + "00 h")
  }

  def getSuffix(isCompressed: Boolean): String = {
    if (isCompressed) {
      ".gz"
    } else {
      ""
    }
  }

  def writeLogFile(path: String, content: Array[Byte]): Unit = {
    val outputStream = if (path.endsWith(".gz")) {
      new GZIPOutputStream(new FileOutputStream(path))
    } else {
      new FileOutputStream(path)
    }
    outputStream.write(content)
    outputStream.close()
    content.length
  }

  private val workerConf = new SparkConf()

  def testOffsetBytes(isCompressed: Boolean): Unit = {
    withTempDir { tmpDir2 =>
      val suffix = getSuffix(isCompressed)
      val f1Path = s"$tmpDir2/f1$suffix"
      writeLogFile(f1Path, "1\n2\n3\n4\n5\n6\n7\n8\n9\n".getBytes(UTF_8))
      val f1Length = Utils.getFileLength(new File(f1Path), workerConf)

      // Read first few bytes
      assert(Utils.offsetBytes(f1Path, f1Length, 0, 5) === "1\n2\n3")

      // Read some middle bytes
      assert(Utils.offsetBytes(f1Path, f1Length, 4, 11) === "3\n4\n5\n6")

      // Read last few bytes
      assert(Utils.offsetBytes(f1Path, f1Length, 12, 18) === "7\n8\n9\n")

      // Read some nonexistent bytes in the beginning
      assert(Utils.offsetBytes(f1Path, f1Length, -5, 5) === "1\n2\n3")

      // Read some nonexistent bytes at the end
      assert(Utils.offsetBytes(f1Path, f1Length, 12, 22) === "7\n8\n9\n")

      // Read some nonexistent bytes on both ends
      assert(Utils.offsetBytes(f1Path, f1Length, -3, 25) === "1\n2\n3\n4\n5\n6\n7\n8\n9\n")
    }
  }

  test("reading offset bytes of a file") {
    testOffsetBytes(isCompressed = false)
  }

  test("reading offset bytes of a file (compressed)") {
    testOffsetBytes(isCompressed = true)
  }

  def testOffsetBytesMultipleFiles(isCompressed: Boolean): Unit = {
    withTempDir { tmpDir =>
      val suffix = getSuffix(isCompressed)
      val files = (1 to 3).map(i =>
        new File(tmpDir, i.toString + suffix)) :+ new File(tmpDir, "4")
      writeLogFile(files(0).getAbsolutePath, "0123456789".getBytes(UTF_8))
      writeLogFile(files(1).getAbsolutePath, "abcdefghij".getBytes(UTF_8))
      writeLogFile(files(2).getAbsolutePath, "ABCDEFGHIJ".getBytes(UTF_8))
      writeLogFile(files(3).getAbsolutePath, "9876543210".getBytes(UTF_8))
      val fileLengths = files.map(Utils.getFileLength(_, workerConf))

      // Read first few bytes in the 1st file
      assert(Utils.offsetBytes(files, fileLengths, 0, 5) === "01234")

      // Read bytes within the 1st file
      assert(Utils.offsetBytes(files, fileLengths, 5, 8) === "567")

      // Read bytes across 1st and 2nd file
      assert(Utils.offsetBytes(files, fileLengths, 8, 18) === "89abcdefgh")

      // Read bytes across 1st, 2nd and 3rd file
      assert(Utils.offsetBytes(files, fileLengths, 5, 24) === "56789abcdefghijABCD")

      // Read bytes across 3rd and 4th file
      assert(Utils.offsetBytes(files, fileLengths, 25, 35) === "FGHIJ98765")

      // Read some nonexistent bytes in the beginning
      assert(Utils.offsetBytes(files, fileLengths, -5, 18) === "0123456789abcdefgh")

      // Read some nonexistent bytes at the end
      assert(Utils.offsetBytes(files, fileLengths, 18, 45) === "ijABCDEFGHIJ9876543210")

      // Read some nonexistent bytes on both ends
      assert(Utils.offsetBytes(files, fileLengths, -5, 45) ===
        "0123456789abcdefghijABCDEFGHIJ9876543210")
    }
  }

  test("reading offset bytes across multiple files") {
    testOffsetBytesMultipleFiles(isCompressed = false)
  }

  test("reading offset bytes across multiple files (compressed)") {
    testOffsetBytesMultipleFiles(isCompressed = true)
  }

  test("deserialize long value") {
    val testval : Long = 9730889947L
    val bbuf = ByteBuffer.allocate(8)
    assert(bbuf.hasArray)
    bbuf.order(ByteOrder.BIG_ENDIAN)
    bbuf.putLong(testval)
    assert(bbuf.array.length === 8)
    assert(Utils.deserializeLongValue(bbuf.array) === testval)
  }

  test("writeByteBuffer should not change ByteBuffer position") {
    // Test a buffer with an underlying array, for both writeByteBuffer methods.
    val testBuffer = ByteBuffer.wrap(Array[Byte](1, 2, 3, 4))
    assert(testBuffer.hasArray)
    val bytesOut = new ByteBufferOutputStream(4096)
    Utils.writeByteBuffer(testBuffer, bytesOut)
    assert(testBuffer.position() === 0)

    val dataOut = new DataOutputStream(bytesOut)
    Utils.writeByteBuffer(testBuffer, dataOut: DataOutput)
    assert(testBuffer.position() === 0)

    // Test a buffer without an underlying array, for both writeByteBuffer methods.
    val testDirectBuffer = ByteBuffer.allocateDirect(8)
    assert(!testDirectBuffer.hasArray())
    Utils.writeByteBuffer(testDirectBuffer, bytesOut)
    assert(testDirectBuffer.position() === 0)

    Utils.writeByteBuffer(testDirectBuffer, dataOut: DataOutput)
    assert(testDirectBuffer.position() === 0)
  }

  test("get iterator size") {
    val empty = Seq[Int]()
    assert(Utils.getIteratorSize(empty.iterator) === 0L)
    val iterator = Iterator.range(0, 5)
    assert(Utils.getIteratorSize(iterator) === 5L)
  }

  test("getIteratorZipWithIndex") {
    val iterator = Utils.getIteratorZipWithIndex(Iterator(0, 1, 2), -1L + Int.MaxValue)
    assert(iterator.toArray === Array(
      (0, -1L + Int.MaxValue), (1, 0L + Int.MaxValue), (2, 1L + Int.MaxValue)
    ))
    intercept[IllegalArgumentException] {
      Utils.getIteratorZipWithIndex(Iterator(0, 1, 2), -1L)
    }
  }

  test("SPARK-35907: createDirectory") {
    val tmpDir = new File(System.getProperty("java.io.tmpdir"))
    val testDir = new File(tmpDir, "createDirectory" + System.nanoTime())
    val testDirPath = testDir.getCanonicalPath

    // 1. Directory created successfully
    val scenario1 = new File(testDir, "scenario1")
    assert(Utils.createDirectory(scenario1))
    assert(scenario1.exists())
    assert(Utils.createDirectory(testDirPath, "scenario1").exists())

    // 2. Illegal file path
    val scenario2 = new File(testDir, "scenario2".repeat(256))
    assert(!Utils.createDirectory(scenario2))
    assert(!scenario2.exists())
    assertThrows[IOException](Utils.createDirectory(testDirPath, "scenario2".repeat(256)))

    // 3. The parent directory cannot read
    val scenario3 = new File(testDir, "scenario3")
    assert(testDir.canRead)
    assert(testDir.setReadable(false))
    assert(Utils.createDirectory(scenario3))
    assert(scenario3.exists())
    assert(Utils.createDirectory(testDirPath, "scenario3").exists())
    assert(testDir.setReadable(true))

    // 4. The parent directory cannot write
    val scenario4 = new File(testDir, "scenario4")
    assert(testDir.canWrite)
    assert(testDir.setWritable(false))
    // Skip when write permission cannot actually be revoked (e.g., running as root).
    if (!testDir.canWrite) {
      assert(!Utils.createDirectory(scenario4))
      assert(!scenario4.exists())
      assertThrows[IOException](Utils.createDirectory(testDirPath, "scenario4"))
    }
    assert(testDir.setWritable(true))

    // 5. The parent directory cannot execute
    val scenario5 = new File(testDir, "scenario5")
    assert(testDir.canExecute)
    assert(testDir.setExecutable(false))
    // Skip when execute permission cannot actually be revoked (e.g., running as root).
    if (!testDir.canExecute) {
      assert(!Utils.createDirectory(scenario5))
      assert(!scenario5.exists())
      assertThrows[IOException](Utils.createDirectory(testDirPath, "scenario5"))
    }
    assert(testDir.setExecutable(true))

    // The following 3 scenarios are only for the method: createDirectory(File)
    // 6. Symbolic link
    val scenario6 = Files.createSymbolicLink(new File(testDir, "scenario6")
      .toPath, scenario1.toPath).toFile
    assert(Utils.createDirectory(scenario6))
    assert(scenario6.exists())

    // 7. Directory exists
    assert(scenario1.exists())
    assert(Utils.createDirectory(scenario1))
    assert(scenario1.exists())

    // 8. Not directory
    val scenario8 = new File(testDir.getCanonicalPath + File.separator + "scenario8")
    assert(scenario8.createNewFile())
    assert(!Utils.createDirectory(scenario8))
  }

  test("chmod700 leaves rwx------ under concurrent calls on the same path") {
    // Check both the final mode and samples taken during the race: with an atomic chmod every
    // sample is the initial or the final mode, and anything else is a non-atomic interleaving.
    assume(FileSystems.getDefault.supportedFileAttributeViews().contains("posix"))
    withTempDir { dir =>
      val initialPerms = PosixFilePermissions.fromString("rwxr-xr-x")
      val expectedPerms = PosixFilePermissions.fromString("rwx------")
      // Start from a permissive mode so the assertions cannot pass vacuously under umask 077.
      Files.setPosixFilePermissions(dir.toPath, initialPerms)
      assert(Utils.chmod700(dir))
      Files.setPosixFilePermissions(dir.toPath, initialPerms)
      @volatile var observing = true
      // Written only by the observer and read after observer.join(), which synchronizes.
      var brokenStates = Set.empty[java.util.Set[PosixFilePermission]]
      var observerError: Throwable = null
      val observer = new Thread(() => {
        try {
          while (observing) {
            val perms = Files.getPosixFilePermissions(dir.toPath)
            if (perms != initialPerms && perms != expectedPerms) {
              brokenStates += perms
            }
          }
        } catch {
          case t: Throwable => observerError = t
        }
      })
      observer.start()
      try {
        val numThreads = 4
        (1 to 10).foreach { _ =>
          // Align the thread starts to widen the race window.
          val barrier = new CyclicBarrier(numThreads)
          val threads = (1 to numThreads).map { _ =>
            new Thread(() => {
              barrier.await()
              (1 to 20).foreach(_ => Utils.chmod700(dir))
            })
          }
          threads.foreach(_.start())
          threads.foreach(_.join())
          assert(Files.getPosixFilePermissions(dir.toPath) === expectedPerms)
          // Reset so the next round also races from the permissive mode.
          Files.setPosixFilePermissions(dir.toPath, initialPerms)
        }
      } finally {
        observing = false
        observer.join()
      }
      assert(observerError == null, s"Observer thread failed: $observerError")
      assert(brokenStates.isEmpty, s"Observed non-atomic permission states: $brokenStates")
    }
  }

  test("chmod700 returns false instead of throwing for a nonexistent path") {
    val missing = new File(System.getProperty("java.io.tmpdir"), "chmod700-" + System.nanoTime())
    assert(!Utils.chmod700(missing))
  }

  test("chmod700 returns false for an empty path") {
    // The NIO empty path resolves to the process working directory; chmod700 must not touch it.
    assert(!Utils.chmod700(new File("")))
  }

  test("doesDirectoryContainFilesNewerThan") {
    // create some temporary directories and files
    withTempDir { parent =>
      // The parent directory has two child directories
      val child1: File = Utils.createTempDir(parent.getCanonicalPath)
      val child2: File = Utils.createTempDir(parent.getCanonicalPath)
      val child3: File = Utils.createTempDir(child1.getCanonicalPath)
      // set the last modified time of child1 to 30 secs old
      child1.setLastModified(System.currentTimeMillis() - (1000 * 30))

      // although child1 is old, child2 is still new so return true
      assert(Utils.doesDirectoryContainAnyNewFiles(parent, 5))

      child2.setLastModified(System.currentTimeMillis - (1000 * 30))
      assert(Utils.doesDirectoryContainAnyNewFiles(parent, 5))

      parent.setLastModified(System.currentTimeMillis - (1000 * 30))
      // although parent and its immediate children are new, child3 is still old
      // we expect a full recursive search for new files.
      assert(Utils.doesDirectoryContainAnyNewFiles(parent, 5))

      child3.setLastModified(System.currentTimeMillis - (1000 * 30))
      assert(!Utils.doesDirectoryContainAnyNewFiles(parent, 5))
    }
  }

  test("resolveURI") {
    def assertResolves(before: String, after: String): Unit = {
      // This should test only single paths
      assert(before.split(",").length === 1)
      def resolve(uri: String): String = Utils.resolveURI(uri).toString
      assert(resolve(before) === after)
      assert(resolve(after) === after)
      // Repeated invocations of resolveURI should yield the same result
      assert(resolve(resolve(after)) === after)
      assert(resolve(resolve(resolve(after))) === after)
    }
    val rawCwd = System.getProperty("user.dir")
    val cwd = if (Utils.isWindows) s"/$rawCwd".replace("\\", "/") else rawCwd
    assertResolves("hdfs:/root/spark.jar", "hdfs:/root/spark.jar")
    assertResolves("hdfs:///root/spark.jar#app.jar", "hdfs:///root/spark.jar#app.jar")
    assertResolves("spark.jar", s"file:$cwd/spark.jar")
    assertResolves("spark.jar#app.jar", s"file:$cwd/spark.jar#app.jar")
    assertResolves("path to/file.txt", s"file:$cwd/path%20to/file.txt")
    if (Utils.isWindows) {
      assertResolves("C:\\path\\to\\file.txt", "file:/C:/path/to/file.txt")
      assertResolves("C:\\path to\\file.txt", "file:/C:/path%20to/file.txt")
    }
    assertResolves("file:/C:/path/to/file.txt", "file:/C:/path/to/file.txt")
    assertResolves("file:///C:/path/to/file.txt", "file:///C:/path/to/file.txt")
    assertResolves("file:/C:/file.txt#alias.txt", "file:/C:/file.txt#alias.txt")
    assertResolves("file:foo", "file:foo")
    assertResolves("file:foo:baby", "file:foo:baby")
  }

  test("resolveURIs with multiple paths") {
    def assertResolves(before: String, after: String): Unit = {
      def resolve(uri: String): String = Utils.resolveURIs(uri)
      assert(resolve(before) === after)
      assert(resolve(after) === after)
      // Repeated invocations of resolveURIs should yield the same result
      assert(resolve(resolve(after)) === after)
      assert(resolve(resolve(resolve(after))) === after)
    }
    val rawCwd = System.getProperty("user.dir")
    val cwd = if (Utils.isWindows) s"/$rawCwd".replace("\\", "/") else rawCwd
    assertResolves("jar1,jar2", s"file:$cwd/jar1,file:$cwd/jar2")
    assertResolves("file:/jar1,file:/jar2", "file:/jar1,file:/jar2")
    assertResolves("hdfs:/jar1,file:/jar2,jar3", s"hdfs:/jar1,file:/jar2,file:$cwd/jar3")
    assertResolves("hdfs:/jar1,file:/jar2,jar3,jar4#jar5,path to/jar6",
      s"hdfs:/jar1,file:/jar2,file:$cwd/jar3,file:$cwd/jar4#jar5,file:$cwd/path%20to/jar6")
    if (Utils.isWindows) {
      assertResolves("""hdfs:/jar1,file:/jar2,jar3,C:\pi.py#py.pi,C:\path to\jar4""",
        s"hdfs:/jar1,file:/jar2,file:$cwd/jar3,file:/C:/pi.py%23py.pi,file:/C:/path%20to/jar4")
    }
    assertResolves(",jar1,jar2", s"file:$cwd/jar1,file:$cwd/jar2")
    // Also test resolveURIs with single paths
    assertResolves("hdfs:/root/spark.jar", "hdfs:/root/spark.jar")
  }

  test("nonLocalPaths") {
    assert(Utils.nonLocalPaths("spark.jar") === Array.empty)
    assert(Utils.nonLocalPaths("file:/spark.jar") === Array.empty)
    assert(Utils.nonLocalPaths("file:///spark.jar") === Array.empty)
    assert(Utils.nonLocalPaths("local:/spark.jar") === Array.empty)
    assert(Utils.nonLocalPaths("local:///spark.jar") === Array.empty)
    assert(Utils.nonLocalPaths("hdfs:/spark.jar") === Array("hdfs:/spark.jar"))
    assert(Utils.nonLocalPaths("hdfs:///spark.jar") === Array("hdfs:///spark.jar"))
    assert(Utils.nonLocalPaths("file:/spark.jar,local:/smart.jar,family.py") === Array.empty)
    assert(Utils.nonLocalPaths("local:/spark.jar,file:/smart.jar,family.py") === Array.empty)
    assert(Utils.nonLocalPaths("hdfs:/spark.jar,s3:/smart.jar") ===
      Array("hdfs:/spark.jar", "s3:/smart.jar"))
    assert(Utils.nonLocalPaths("hdfs:/spark.jar,path to/a.jar,s3:/smart.jar") ===
      Array("hdfs:/spark.jar", "s3:/smart.jar"))
    assert(Utils.nonLocalPaths("hdfs:/spark.jar,s3:/smart.jar,local.py,file:/hello/pi.py") ===
      Array("hdfs:/spark.jar", "s3:/smart.jar"))
    assert(Utils.nonLocalPaths("local.py,hdfs:/spark.jar,file:/hello/pi.py,s3:/smart.jar") ===
      Array("hdfs:/spark.jar", "s3:/smart.jar"))

    // Test Windows paths
    assert(Utils.nonLocalPaths("C:/some/path.jar", testWindows = true) === Array.empty)
    assert(Utils.nonLocalPaths("file:/C:/some/path.jar", testWindows = true) === Array.empty)
    assert(Utils.nonLocalPaths("file:///C:/some/path.jar", testWindows = true) === Array.empty)
    assert(Utils.nonLocalPaths("local:/C:/some/path.jar", testWindows = true) === Array.empty)
    assert(Utils.nonLocalPaths("local:///C:/some/path.jar", testWindows = true) === Array.empty)
    assert(Utils.nonLocalPaths("hdfs:/a.jar,C:/my.jar,s3:/another.jar", testWindows = true) ===
      Array("hdfs:/a.jar", "s3:/another.jar"))
    assert(Utils.nonLocalPaths("D:/your.jar,hdfs:/a.jar,s3:/another.jar", testWindows = true) ===
      Array("hdfs:/a.jar", "s3:/another.jar"))
    assert(Utils.nonLocalPaths("hdfs:/a.jar,s3:/another.jar,e:/our.jar", testWindows = true) ===
      Array("hdfs:/a.jar", "s3:/another.jar"))
  }

  test("isBindCollision") {
    // Negatives
    assert(!Utils.isBindCollision(null))
    assert(!Utils.isBindCollision(new Exception))
    assert(!Utils.isBindCollision(new Exception(new Exception)))
    assert(!Utils.isBindCollision(new Exception(new BindException)))

    // Positives
    val be = new BindException("Random Message")
    val be1 = new Exception(new BindException("Random Message"))
    val be2 = new Exception(new Exception(new BindException("Random Message")))
    assert(Utils.isBindCollision(be))
    assert(Utils.isBindCollision(be1))
    assert(Utils.isBindCollision(be2))

    // Actual bind exception
    var server1: ServerSocket = null
    var server2: ServerSocket = null
    try {
      server1 = new java.net.ServerSocket(0)
      server2 = new java.net.ServerSocket(server1.getLocalPort)
    } catch {
      case e: Exception =>
        assert(e.isInstanceOf[java.net.BindException])
        assert(Utils.isBindCollision(e))
    } finally {
      Option(server1).foreach(_.close())
      Option(server2).foreach(_.close())
    }
  }

  // Test for using the util function to change our log levels.
  test("log4j log level change") {
    val rootLogger = org.apache.logging.log4j.LogManager.getRootLogger()
    val current = rootLogger.getLevel()
    try {
      Utils.setLogLevel(Level.ALL)
      assert(rootLogger.getLevel == Level.ALL)
      // Assert enablement on the root logger that `Utils.setLogLevel` controls directly, rather
      // than on this suite's own logger. The latter is fragile: if the logging configuration
      // contains an intermediate `org.apache.spark*` LoggerConfig, the suite logger resolves to
      // that config instead of root, so its effective level no longer tracks `setLogLevel` even
      // though the root level is updated correctly (as the `getLevel` assertions confirm).
      assert(rootLogger.isInfoEnabled())
      Utils.setLogLevel(Level.ERROR)
      assert(rootLogger.getLevel == Level.ERROR)
      assert(!rootLogger.isInfoEnabled())
      assert(rootLogger.isErrorEnabled())
    } finally {
      // Best effort at undoing changes this test made.
      Utils.setLogLevel(current)
    }
  }

  test("deleteRecursively") {
    val tempDir1 = Utils.createTempDir()
    assert(tempDir1.exists())
    Utils.deleteRecursively(tempDir1)
    assert(!tempDir1.exists())

    val tempDir2 = Utils.createTempDir()
    val sourceFile1 = new File(tempDir2, "foo.txt")
    Utils.touch(sourceFile1)
    assert(sourceFile1.exists())
    Utils.deleteRecursively(sourceFile1)
    assert(!sourceFile1.exists())

    val tempDir3 = new File(tempDir2, "subdir")
    assert(tempDir3.mkdir())
    val sourceFile2 = new File(tempDir3, "bar.txt")
    Utils.touch(sourceFile2)
    assert(sourceFile2.exists())
    Utils.deleteRecursively(tempDir2)
    assert(!tempDir2.exists())
    assert(!tempDir3.exists())
    assert(!sourceFile2.exists())
  }

  test("SPARK-50716: deleteRecursively - SymbolicLink To File") {
    val tempDir = Utils.createTempDir()
    val sourceFile = new File(tempDir, "foo.txt")
    Files.writeString(sourceFile.toPath, "Some content")
    assert(sourceFile.exists())

    val symlinkFile = new File(tempDir, "bar.txt")
    Files.createSymbolicLink(symlinkFile.toPath, sourceFile.toPath)

    // Check that the symlink was created successfully
    assert(Files.isSymbolicLink(symlinkFile.toPath))
    Utils.deleteRecursively(tempDir)

    // Verify that everything is deleted
    assert(!tempDir.exists)
  }

  test("SPARK-50716: deleteRecursively - SymbolicLink To Dir") {
    val tempDir = Utils.createTempDir()
    val sourceDir = new File(tempDir, "sourceDir")
    assert(sourceDir.mkdir())
    val sourceFile = new File(sourceDir, "file.txt")
    Files.writeString(sourceFile.toPath, "Some content")

    val symlinkDir = new File(tempDir, "targetDir")
    Files.createSymbolicLink(symlinkDir.toPath, sourceDir.toPath)

    // Check that the symlink was created successfully
    assert(Files.isSymbolicLink(symlinkDir.toPath))

    // Now delete recursively
    Utils.deleteRecursively(tempDir)

    // Verify that everything is deleted
    assert(!tempDir.exists)
  }

  test("loading properties from file") {
    withTempDir { tmpDir =>
      val outFile = File.createTempFile("test-load-spark-properties", "test", tmpDir)
      System.setProperty("spark.test.fileNameLoadB", "2")
      Files.writeString(outFile.toPath, "spark.test.fileNameLoadA true\n" +
        "spark.test.fileNameLoadB 1\n")
      val properties = Utils.getPropertiesFromFile(outFile.getAbsolutePath)
      properties
        .filter { case (k, v) => k.startsWith("spark.")}
        .foreach { case (k, v) => sys.props.getOrElseUpdate(k, v)}
      val sparkConf = new SparkConf
      assert(sparkConf.getBoolean("spark.test.fileNameLoadA", false))
      assert(sparkConf.getInt("spark.test.fileNameLoadB", 1) === 2)
    }
  }

  test("timeIt with prepare") {
    var cnt = 0
    val prepare = () => {
      cnt += 1
      Thread.sleep(1000)
    }
    val time = Utils.timeIt(2)({}, Some(prepare))
    require(cnt === 2, "prepare should be called twice")
    require(time < TimeUnit.MILLISECONDS.toNanos(500), "preparation time should not count")
  }

  test("fetch hcfs dir") {
    withTempDir { tempDir =>
      val sourceDir = new File(tempDir, "source-dir")
      sourceDir.mkdir()
      val innerSourceDir = Utils.createTempDir(root = sourceDir.getPath)
      val sourceFile = File.createTempFile("someprefix", "somesuffix", innerSourceDir)
      val targetDir = new File(tempDir, "target-dir")
      Files.writeString(sourceFile.toPath, "some text")

      val path =
        if (Utils.isWindows) {
          new Path("file:/" + sourceDir.getAbsolutePath.replace("\\", "/"))
        } else {
          new Path("file://" + sourceDir.getAbsolutePath)
        }
      val conf = new Configuration()
      val fs = Utils.getHadoopFileSystem(path.toString, conf)

      assert(!targetDir.isDirectory())
      Utils.fetchHcfsFile(path, targetDir, fs, new SparkConf(), conf, false)
      assert(targetDir.isDirectory())

      // Copy again to make sure it doesn't error if the dir already exists.
      Utils.fetchHcfsFile(path, targetDir, fs, new SparkConf(), conf, false)

      val destDir = new File(targetDir, sourceDir.getName())
      assert(destDir.isDirectory())

      val destInnerDir = new File(destDir, innerSourceDir.getName)
      assert(destInnerDir.isDirectory())

      val destInnerFile = new File(destInnerDir, sourceFile.getName)
      assert(destInnerFile.isFile())

      val filePath =
        if (Utils.isWindows) {
          new Path("file:/" + sourceFile.getAbsolutePath.replace("\\", "/"))
        } else {
          new Path("file://" + sourceFile.getAbsolutePath)
        }
      val testFileDir = new File(tempDir, "test-filename")
      val testFileName = "testFName"
      val testFilefs = Utils.getHadoopFileSystem(filePath.toString, conf)
      Utils.fetchHcfsFile(filePath, testFileDir, testFilefs, new SparkConf(),
        conf, false, Some(testFileName))
      val newFileName = new File(testFileDir, testFileName)
      assert(newFileName.isFile())
    }
  }

  test("shutdown hook manager") {
    val manager = new SparkShutdownHookManager()
    val output = new ListBuffer[Int]()

    val hook1 = manager.add(1, () => output += 1)
    manager.add(3, () => output += 3)
    manager.add(2, () => output += 2)
    manager.add(4, () => output += 4)
    manager.add(Int.MinValue, () => output += Int.MinValue)
    manager.add(Int.MinValue, () => output += Int.MinValue)
    manager.add(Int.MaxValue, () => output += Int.MaxValue)
    manager.add(Int.MaxValue, () => output += Int.MaxValue)
    manager.remove(hook1)

    manager.runAll()
    assert(output.toList === List(Int.MaxValue, Int.MaxValue, 4, 3, 2, Int.MinValue, Int.MinValue))
  }

  test("isInDirectory") {
    val tmpDir = new File(sys.props("java.io.tmpdir"))
    val parentDir = new File(tmpDir, "parent-dir")
    val childDir1 = new File(parentDir, "child-dir-1")
    val childDir1b = new File(parentDir, "child-dir-1b")
    val childFile1 = new File(parentDir, "child-file-1.txt")
    val childDir2 = new File(childDir1, "child-dir-2")
    val childDir2b = new File(childDir1, "child-dir-2b")
    val childFile2 = new File(childDir1, "child-file-2.txt")
    val childFile3 = new File(childDir2, "child-file-3.txt")
    val nullFile: File = null
    parentDir.mkdir()
    childDir1.mkdir()
    childDir1b.mkdir()
    childDir2.mkdir()
    childDir2b.mkdir()
    childFile1.createNewFile()
    childFile2.createNewFile()
    childFile3.createNewFile()

    // Identity
    assert(Utils.isInDirectory(parentDir, parentDir))
    assert(Utils.isInDirectory(childDir1, childDir1))
    assert(Utils.isInDirectory(childDir2, childDir2))

    // Valid ancestor-descendant pairs
    assert(Utils.isInDirectory(parentDir, childDir1))
    assert(Utils.isInDirectory(parentDir, childFile1))
    assert(Utils.isInDirectory(parentDir, childDir2))
    assert(Utils.isInDirectory(parentDir, childFile2))
    assert(Utils.isInDirectory(parentDir, childFile3))
    assert(Utils.isInDirectory(childDir1, childDir2))
    assert(Utils.isInDirectory(childDir1, childFile2))
    assert(Utils.isInDirectory(childDir1, childFile3))
    assert(Utils.isInDirectory(childDir2, childFile3))

    // Inverted ancestor-descendant pairs should fail
    assert(!Utils.isInDirectory(childDir1, parentDir))
    assert(!Utils.isInDirectory(childDir2, parentDir))
    assert(!Utils.isInDirectory(childDir2, childDir1))
    assert(!Utils.isInDirectory(childFile1, parentDir))
    assert(!Utils.isInDirectory(childFile2, parentDir))
    assert(!Utils.isInDirectory(childFile3, parentDir))
    assert(!Utils.isInDirectory(childFile2, childDir1))
    assert(!Utils.isInDirectory(childFile3, childDir1))
    assert(!Utils.isInDirectory(childFile3, childDir2))

    // Non-existent files or directories should fail
    assert(!Utils.isInDirectory(parentDir, new File(parentDir, "one.txt")))
    assert(!Utils.isInDirectory(parentDir, new File(parentDir, "one/two.txt")))
    assert(!Utils.isInDirectory(parentDir, new File(parentDir, "one/two/three.txt")))

    // Siblings should fail
    assert(!Utils.isInDirectory(childDir1, childDir1b))
    assert(!Utils.isInDirectory(childDir1, childFile1))
    assert(!Utils.isInDirectory(childDir2, childDir2b))
    assert(!Utils.isInDirectory(childDir2, childFile2))

    // Null files should fail without throwing NPE
    assert(!Utils.isInDirectory(parentDir, nullFile))
    assert(!Utils.isInDirectory(childFile3, nullFile))
    assert(!Utils.isInDirectory(nullFile, parentDir))
    assert(!Utils.isInDirectory(nullFile, childFile3))
  }

  test("circular buffer: if nothing was written to the buffer, display nothing") {
    val buffer = new CircularBuffer(4)
    assert(buffer.toString === "")
  }

  test("circular buffer: if the buffer isn't full, print only the contents written") {
    val buffer = new CircularBuffer(10)
    val stream = new PrintStream(buffer, true, UTF_8.name())
    stream.print("test")
    assert(buffer.toString === "test")
  }

  test("circular buffer: data written == size of the buffer") {
    val buffer = new CircularBuffer(4)
    val stream = new PrintStream(buffer, true, UTF_8.name())

    // fill the buffer to its exact size so that it just hits overflow
    stream.print("test")
    assert(buffer.toString === "test")

    // add more data to the buffer
    stream.print("12")
    assert(buffer.toString === "st12")
  }

  test("circular buffer: multiple overflow") {
    val buffer = new CircularBuffer(25)
    val stream = new PrintStream(buffer, true, UTF_8.name())

    stream.print("test circular test circular test circular test circular test circular")
    assert(buffer.toString === "st circular test circular")
  }

  test("isDynamicAllocationEnabled") {
    val conf = new SparkConf()
    conf.set("spark.master", "yarn")
    conf.set(SUBMIT_DEPLOY_MODE, "client")
    assert(Utils.isDynamicAllocationEnabled(conf) === false)
    assert(Utils.isDynamicAllocationEnabled(
      conf.set(DYN_ALLOCATION_ENABLED, false)) === false)
    assert(Utils.isDynamicAllocationEnabled(
      conf.set(DYN_ALLOCATION_ENABLED, true)))
    assert(Utils.isDynamicAllocationEnabled(
      conf.set("spark.executor.instances", "1")))
    assert(Utils.isDynamicAllocationEnabled(
      conf.set("spark.executor.instances", "0")))
    assert(Utils.isDynamicAllocationEnabled(conf.set("spark.master", "local")) === false)
    assert(Utils.isDynamicAllocationEnabled(conf.set(DYN_ALLOCATION_TESTING, true)))
  }

  test("getDynamicAllocationInitialExecutors") {
    val conf = new SparkConf()
    assert(Utils.getDynamicAllocationInitialExecutors(conf) === 0)
    assert(Utils.getDynamicAllocationInitialExecutors(
      conf.set(DYN_ALLOCATION_MIN_EXECUTORS, 3)) === 3)
    assert(Utils.getDynamicAllocationInitialExecutors( // should use minExecutors
      conf.set("spark.executor.instances", "2")) === 3)
    assert(Utils.getDynamicAllocationInitialExecutors( // should use executor.instances
      conf.set("spark.executor.instances", "4")) === 4)
    assert(Utils.getDynamicAllocationInitialExecutors( // should use executor.instances
      conf.set(DYN_ALLOCATION_INITIAL_EXECUTORS, 3)) === 4)
    assert(Utils.getDynamicAllocationInitialExecutors( // should use initialExecutors
      conf.set(DYN_ALLOCATION_INITIAL_EXECUTORS, 5)) === 5)
    assert(Utils.getDynamicAllocationInitialExecutors( // should use minExecutors
      conf.set(DYN_ALLOCATION_INITIAL_EXECUTORS, 2)
        .set("spark.executor.instances", "1")) === 3)
  }

  test("Set Spark CallerContext") {
    currentAuditContext.reset
    new CallerContext("test",
      Some("upstream"),
      Some("app"),
      Some("attempt"),
      Some(1),
      Some(2),
      Some(3),
      Some(4),
      Some(5)).setCurrentContext()
    val expected = s"SPARK_test_app_attempt_JId_1_SId_2_3_TId_4_5_upstream"
    assert(expected === HadoopCallerContext.getCurrent.toString)
    assert(expected === currentAuditContext.get("spark"))
  }

  test("encodeFileNameToURIRawPath") {
    assert(Utils.encodeFileNameToURIRawPath("abc") === "abc")
    assert(Utils.encodeFileNameToURIRawPath("abc xyz") === "abc%20xyz")
    assert(Utils.encodeFileNameToURIRawPath("abc:xyz") === "abc:xyz")
  }

  test("decodeFileNameInURI") {
    assert(Utils.decodeFileNameInURI(new URI("files:///abc/xyz")) === "xyz")
    assert(Utils.decodeFileNameInURI(new URI("files:///abc")) === "abc")
    assert(Utils.decodeFileNameInURI(new URI("files:///abc%20xyz")) === "abc xyz")
  }

  test("Kill process") {
    // Verify that we can terminate a process even if it is in a bad state. This is only run
    // on UNIX since it does some OS specific things to verify the correct behavior.
    if (Utils.isUnix) {
      def pidExists(pid: Long): Boolean = {
        val p = Runtime.getRuntime.exec(Array("kill", "-0", s"$pid"))
        p.waitFor()
        p.exitValue() == 0
      }

      def signal(pid: Long, s: String): Unit = {
        val p = Runtime.getRuntime.exec(Array("kill", s"-$s", s"$pid"))
        p.waitFor()
      }

      // Start up a process that runs 'sleep 10'. Terminate the process and assert it takes
      // less time and the process is no longer there.
      val startTimeNs = System.nanoTime()
      var process = new ProcessBuilder("sleep", "10").start()
      var pid = process.toHandle.pid()
      try {
        assert(pidExists(pid))
        val terminated = Utils.terminateProcess(process, 5000)
        assert(terminated.isDefined)
        process.waitFor(5, TimeUnit.SECONDS)
        val durationNs = System.nanoTime() - startTimeNs
        assert(durationNs < TimeUnit.SECONDS.toNanos(5))
        assert(!pidExists(pid))
      } finally {
        // Forcibly kill the test process just in case.
        signal(pid, "SIGKILL")
      }

      // We'll make sure that forcibly terminating a process works by
      // creating a very misbehaving process. It ignores SIGTERM and has been SIGSTOPed. On
      // older versions of java, this will *not* terminate.
      val file = File.createTempFile("temp-file-name", ".tmp")
      file.deleteOnExit()
      val cmd =
        s"""
           |#!/usr/bin/env bash
           |trap "" SIGTERM
           |sleep 10
         """.stripMargin
      Files.writeString(file.toPath, cmd)
      file.getAbsoluteFile.setExecutable(true)

      process = new ProcessBuilder(file.getAbsolutePath).start()
      pid = process.toHandle.pid()
      try {
        signal(pid, "SIGSTOP")
        val startNs = System.nanoTime()
        val terminated = Utils.terminateProcess(process, 5000)
        assert(terminated.isDefined)
        process.waitFor(5, TimeUnit.SECONDS)
        val duration = System.nanoTime() - startNs
        // add a little extra time to allow a force kill to finish
        assert(duration < TimeUnit.SECONDS.toNanos(6))
        assert(!pidExists(pid))
      } finally {
        signal(pid, "SIGKILL")
      }
    }
  }

  test("chi square test of randomizeInPlace") {
    // Parameters
    val arraySize = 10
    val numTrials = 1000
    val threshold = 0.05
    val seed = 1L

    // results(i)(j): how many times Utils.randomize moves an element from position j to position i
    val results = Array.ofDim[Long](arraySize, arraySize)

    // This must be seeded because even a fair random process will fail this test with
    // probability equal to the value of `threshold`, which is inconvenient for a unit test.
    val rand = new java.util.Random(seed)
    val range = 0 until arraySize

    for {
      _ <- 0 until numTrials
      trial = Utils.randomizeInPlace(range.toArray, rand)
      i <- range
    } results(i)(trial(i)) += 1L

    val chi = new ChiSquareTest()

    // We expect an even distribution; this array will be rescaled by `chiSquareTest`
    val expected = createArray(arraySize * arraySize, 1.0)
    val observed = results.flatten

    // Performs Pearson's chi-squared test. Using the sum-of-squares as the test statistic, gives
    // the probability of a uniform distribution producing results as extreme as `observed`
    val pValue = chi.chiSquareTest(expected, observed)

    assert(pValue > threshold)
  }

  test("ThreadInfoOrdering") {
    val task1T = mock[ThreadInfo]
    when(task1T.getThreadId).thenReturn(11L)
    when(task1T.getThreadName)
      .thenReturn("Executor task launch worker for task 1.0 in stage 1.0 (TID 11)")
    when(task1T.toString)
      .thenReturn("Executor task launch worker for task 1.0 in stage 1.0 (TID 11)")

    val task2T = mock[ThreadInfo]
    when(task2T.getThreadId).thenReturn(12L)
    when(task2T.getThreadName)
      .thenReturn("Executor task launch worker for task 2.0 in stage 1.0 (TID 22)")
    when(task2T.toString)
      .thenReturn("Executor task launch worker for task 2.0 in stage 1.0 (TID 22)")

    val connectExecuteOp1T = mock[ThreadInfo]
    when(connectExecuteOp1T.getThreadId).thenReturn(21L)
    when(connectExecuteOp1T.getThreadName)
      .thenReturn("SparkConnectExecuteThread_opId=16148fb4-4189-43c3-b8d4-8b3b6ddd41c7")
    when(connectExecuteOp1T.toString)
      .thenReturn("SparkConnectExecuteThread_opId=16148fb4-4189-43c3-b8d4-8b3b6ddd41c7")

    val connectExecuteOp2T = mock[ThreadInfo]
    when(connectExecuteOp2T.getThreadId).thenReturn(22L)
    when(connectExecuteOp2T.getThreadName)
      .thenReturn("SparkConnectExecuteThread_opId=4e4d1cac-ffde-46c1-b7c2-808b726cb47e")
    when(connectExecuteOp2T.toString)
      .thenReturn("SparkConnectExecuteThread_opId=4e4d1cac-ffde-46c1-b7c2-808b726cb47e")

    val sorted = Seq(connectExecuteOp1T, connectExecuteOp2T, task1T, task2T)
      .sorted(Utils.threadInfoOrdering)
    assert(sorted === Seq(task1T, task2T, connectExecuteOp1T, connectExecuteOp2T))
  }

  test("redact sensitive information") {
    val sparkConf = new SparkConf

    // Set some secret keys
    val secretKeys = Seq(
      "spark.executorEnv.HADOOP_CREDSTORE_PASSWORD",
      "spark.executorEnv.OPENAI_API_KEY",
      "spark.hadoop.fs.s3.awsAccessKeyId",
      "spark.hadoop.fs.s3a.access.key",
      "spark.my.api.key",
      "spark.my.api-key",
      "spark.my.apiKey",
      "spark.my.password",
      "spark.my.sECreT",
      "spark.sql.catalog.mycatalog.credential")
    secretKeys.foreach { key => sparkConf.set(key, "sensitive_value") }
    // Set a non-secret key
    sparkConf.set("spark.regular.property", "regular_value")
    sparkConf.set("spark.hadoop.fs.s3a.access_key", "regular_value")
    // Set a property with a regular key but secret in the value
    sparkConf.set("spark.sensitive.property", "has_secret_in_value")

    // Redact sensitive information
    val redactedConf = Utils.redact(sparkConf, sparkConf.getAll).toMap

    // Assert that secret information got redacted while the regular property remained the same
    secretKeys.foreach { key => assert(redactedConf(key) === Utils.REDACTION_REPLACEMENT_TEXT) }
    assert(redactedConf("spark.regular.property") === "regular_value")
    assert(redactedConf("spark.sensitive.property") === Utils.REDACTION_REPLACEMENT_TEXT)
    assert(redactedConf("spark.hadoop.fs.s3a.access.key") === Utils.REDACTION_REPLACEMENT_TEXT)
    assert(redactedConf("spark.hadoop.fs.s3a.access_key") === "regular_value")
  }

  test("redact sensitive information in command line args") {
    val sparkConf = new SparkConf

    // Set some secret keys
    val secretKeysWithSameValue = Seq(
      "spark.executorEnv.HADOOP_CREDSTORE_PASSWORD",
      "spark.my.password",
      "spark.my.sECreT")
    val cmdArgsForSecretWithSameValue = secretKeysWithSameValue.map(s => s"-D$s=sensitive_value")

    val secretKeys = secretKeysWithSameValue ++ Seq("spark.your.password")
    val cmdArgsForSecret = cmdArgsForSecretWithSameValue ++ Seq(
      // Have '=' twice
      "-Dspark.your.password=sensitive=sensitive2"
    )

    val ignoredArgs = Seq(
      // starts with -D but no assignment
      "-Ddummy",
      // secret value contained not starting with -D (we don't care about this case for now)
      "spark.my.password=sensitive_value",
      // edge case: not started with -D, but matched pattern after first '-'
      "--Dspark.my.password=sensitive_value")

    val cmdArgs = cmdArgsForSecret ++ ignoredArgs ++ Seq(
      // Set a non-secret key
      "-Dspark.regular.property=regular_value",
      // Set a property with a regular key but secret in the value
      "-Dspark.sensitive.property=has_secret_in_value")

    // Redact sensitive information
    val redactedCmdArgs = Utils.redactCommandLineArgs(sparkConf, cmdArgs)

    // These arguments should be left as they were:
    // 1) argument without -D option is not applied
    // 2) -D option without key-value assignment is not applied
    assert(ignoredArgs.forall(redactedCmdArgs.contains))

    val redactedCmdArgMap = redactedCmdArgs.filterNot(ignoredArgs.contains).map { cmd =>
      val keyValue = cmd.substring("-D".length).split("=")
      keyValue(0) -> keyValue.tail.mkString("=")
    }.toMap

    // Assert that secret information got redacted while the regular property remained the same
    secretKeys.foreach { key =>
      assert(redactedCmdArgMap(key) === Utils.REDACTION_REPLACEMENT_TEXT)
    }

    assert(redactedCmdArgMap("spark.regular.property") === "regular_value")
    assert(redactedCmdArgMap("spark.sensitive.property") === Utils.REDACTION_REPLACEMENT_TEXT)
  }

  test("redact sensitive information in sequence of key value pairs") {
    val secretKeys = Some("my.password".r)
    assert(Utils.redact(secretKeys, Seq(("spark.my.password", "12345"))) ===
      Seq(("spark.my.password", Utils.REDACTION_REPLACEMENT_TEXT)))
    assert(Utils.redact(secretKeys, Seq(("anything", "spark.my.password=12345"))) ===
      Seq(("anything", Utils.REDACTION_REPLACEMENT_TEXT)))
    assert(Utils.redact(secretKeys, Seq((999, "spark.my.password=12345"))) ===
      Seq((999, Utils.REDACTION_REPLACEMENT_TEXT)))
    // Do not redact when value type is not string
    assert(Utils.redact(secretKeys, Seq(("my.password", 12345))) ===
      Seq(("my.password", 12345)))
  }

  test("tryWithSafeFinally") {
    var e = new Error("Block0")
    val finallyBlockError = new Error("Finally Block")
    var isErrorOccurred = false
    // if the try and finally blocks throw different exception instances
    try {
      Utils.tryWithSafeFinally { throw e }(finallyBlock = { throw finallyBlockError })
    } catch {
      case t: Error =>
        assert(t.getSuppressed.head == finallyBlockError)
        isErrorOccurred = true
    }
    assert(isErrorOccurred)
    // if the try and finally blocks throw the same exception instance then it should not
    // try to add to suppressed and get IllegalArgumentException
    e = new Error("Block1")
    isErrorOccurred = false
    try {
      Utils.tryWithSafeFinally { throw e }(finallyBlock = { throw e })
    } catch {
      case t: Error =>
        assert(t.getSuppressed.length == 0)
        isErrorOccurred = true
    }
    assert(isErrorOccurred)
    // if the try throws the exception and finally doesn't throw exception
    e = new Error("Block2")
    isErrorOccurred = false
    try {
      Utils.tryWithSafeFinally { throw e }(finallyBlock = {})
    } catch {
      case t: Error =>
        assert(t.getSuppressed.length == 0)
        isErrorOccurred = true
    }
    assert(isErrorOccurred)
    // if the try and finally block don't throw exception
    Utils.tryWithSafeFinally {}(finallyBlock = {})
  }

  test("tryWithSafeFinallyAndFailureCallbacks") {
    var e = new Error("Block0")
    val catchBlockError = new Error("Catch Block")
    val finallyBlockError = new Error("Finally Block")
    var isErrorOccurred = false
    TaskContext.setTaskContext(TaskContext.empty())
    // if the try, catch and finally blocks throw different exception instances
    try {
      Utils.tryWithSafeFinallyAndFailureCallbacks { throw e }(
        catchBlock = { throw catchBlockError }, finallyBlock = { throw finallyBlockError })
    } catch {
      case t: Error =>
        assert(t.getSuppressed.head == catchBlockError)
        assert(t.getSuppressed.last == finallyBlockError)
        isErrorOccurred = true
    }
    assert(isErrorOccurred)
    // if the try, catch and finally blocks throw the same exception instance then it should not
    // try to add to suppressed and get IllegalArgumentException
    e = new Error("Block1")
    isErrorOccurred = false
    try {
      Utils.tryWithSafeFinallyAndFailureCallbacks { throw e }(catchBlock = { throw e },
        finallyBlock = { throw e })
    } catch {
      case t: Error =>
        assert(t.getSuppressed.length == 0)
        isErrorOccurred = true
    }
    assert(isErrorOccurred)
    // if the try throws the exception, catch and finally don't throw exceptions
    e = new Error("Block2")
    isErrorOccurred = false
    try {
      Utils.tryWithSafeFinallyAndFailureCallbacks { throw e }(catchBlock = {}, finallyBlock = {})
    } catch {
      case t: Error =>
        assert(t.getSuppressed.length == 0)
        isErrorOccurred = true
    }
    assert(isErrorOccurred)
    // if the try, catch and finally blocks don't throw exceptions
    Utils.tryWithSafeFinallyAndFailureCallbacks {}(catchBlock = {}, finallyBlock = {})
    TaskContext.unset()
  }

  test("tryWithSafeFailureCallback") {
    // Set a task context, so that the checks below can see whether the helper fails the task.
    val tc = TaskContext.empty()
    TaskContext.withTaskContext(tc) {
      // On success, the result is returned and the callback is not run.
      var callbackRuns = 0
      assert(Utils.tryWithSafeFailureCallback(1)(callbackRuns += 1) === 1)
      assert(callbackRuns === 0)

      // On failure, the callback runs and the original throwable is rethrown, including errors
      // that NonFatal does not match. Unlike tryWithSafeFinallyAndFailureCallbacks, the helper
      // neither logs the original error nor marks the task as failed.
      val e = new InterruptedException("Block")
      val blockLogs = new LogAppender("block error")
      var e1: InterruptedException = null
      withLogAppender(blockLogs, level = Some(Level.WARN)) {
        e1 = intercept[InterruptedException] {
          Utils.tryWithSafeFailureCallback(throw e)(callbackRuns += 1)
        }
      }
      assert(e1 eq e)
      assert(e1.getSuppressed.isEmpty)
      assert(callbackRuns === 1)
      assert(!tc.isFailed())
      assert(!blockLogs.loggingEvents.exists(_.getLevel == Level.ERROR))
      assert(!blockLogs.loggingEvents.exists(_.getThrown eq e))

      // A throwable from the callback is suppressed into the original one.
      val blockError = new Error("Block")
      val callbackError = new Error("Callback")
      val logAppender = new LogAppender("suppressed callback error")
      withLogAppender(logAppender, level = Some(Level.WARN)) {
        val e2 = intercept[Error] {
          Utils.tryWithSafeFailureCallback(throw blockError)(throw callbackError)
        }
        assert(e2 eq blockError)
        assert(e2.getSuppressed.toSeq === Seq(callbackError))
      }
      // The suppressed error is logged, since callers might not log suppressed errors.
      assert(logAppender.loggingEvents.exists(_.getThrown eq callbackError))

      // If the callback rethrows the original throwable, it is not added to itself as suppressed,
      // which would throw an IllegalArgumentException.
      val sameError = new Error("Same")
      val e3 = intercept[Error] {
        Utils.tryWithSafeFailureCallback(throw sameError)(throw sameError)
      }
      assert(e3 eq sameError)
      assert(e3.getSuppressed.isEmpty)
    }
  }

  test("SPARK-62048: tryWithSafeFailureCallback preserves fatal callback errors") {
    val original = new InterruptedException("task interrupted")
    val cleanup = new OutOfMemoryError("cleanup failed")
    val thrown = intercept[OutOfMemoryError] {
      Utils.tryWithSafeFailureCallback(throw original)(throw cleanup)
    }
    assert(thrown eq cleanup)
    assert(thrown.getSuppressed.toSeq === Seq(original))
    assert(Executor.isFatalError(thrown, 1))

    val fatalOriginal = new OutOfMemoryError("block failed")
    val secondFatal = new OutOfMemoryError("cleanup failed")
    val thrownOriginal = intercept[OutOfMemoryError] {
      Utils.tryWithSafeFailureCallback(throw fatalOriginal)(throw secondFatal)
    }
    assert(thrownOriginal eq fatalOriginal)
    assert(thrownOriginal.getSuppressed.toSeq === Seq(secondFatal))

    def taskMemoryError(): SparkOutOfMemoryError = {
      new SparkOutOfMemoryError(
        "_LEGACY_ERROR_USER_RAISED_EXCEPTION", java.util.Collections.singletonMap(
          "errorMessage", "task memory exhausted"))
    }
    val taskFailure = new IllegalStateException("block failed")
    val taskMemoryCleanup = taskMemoryError()
    val thrownTaskFailure = intercept[IllegalStateException] {
      Utils.tryWithSafeFailureCallback(throw taskFailure)(throw taskMemoryCleanup)
    }
    assert(thrownTaskFailure eq taskFailure)
    assert(thrownTaskFailure.getSuppressed.toSeq === Seq(taskMemoryCleanup))

    val taskMemoryOriginal = taskMemoryError()
    val fatalCleanup = new OutOfMemoryError("cleanup failed")
    val thrownFatalCleanup = intercept[OutOfMemoryError] {
      Utils.tryWithSafeFailureCallback(throw taskMemoryOriginal)(throw fatalCleanup)
    }
    assert(thrownFatalCleanup eq fatalCleanup)
    assert(thrownFatalCleanup.getSuppressed.toSeq === Seq(taskMemoryOriginal))

    val blockFailure = new IllegalStateException("block failed")
    val wrappedFatal = new RuntimeException("cleanup failed", new OutOfMemoryError("fatal"))
    val thrownWrapped = intercept[RuntimeException] {
      Utils.tryWithSafeFailureCallback(throw blockFailure)(throw wrappedFatal)
    }
    assert(thrownWrapped eq wrappedFatal)
    assert(thrownWrapped.getSuppressed.toSeq === Seq(blockFailure))
    assert(Executor.isFatalError(thrownWrapped, 5))
  }

  test("SPARK-62048: tryWithSafeFailureCallback reads the configured fatal error depth") {
    val previous = SparkEnv.get
    val env = mock[SparkEnv]
    when(env.conf).thenReturn(new SparkConf(false).set(KILL_ON_FATAL_ERROR_DEPTH, 0))
    SparkEnv.set(env)
    try {
      // A configured depth of 0 is floored to 1, so the callback's own error is still checked.
      val original = new InterruptedException("task interrupted")
      val cleanup = new OutOfMemoryError("cleanup failed")
      val thrown = intercept[OutOfMemoryError] {
        Utils.tryWithSafeFailureCallback(throw original)(throw cleanup)
      }
      assert(thrown eq cleanup)
      assert(thrown.getSuppressed.toSeq === Seq(original))

      // At depth 1 the cause of the callback's error is not checked, unlike the default depth of 5.
      val blockFailure = new IllegalStateException("block failed")
      val wrappedFatal = new RuntimeException("cleanup failed", new OutOfMemoryError("fatal"))
      val thrownWrapped = intercept[IllegalStateException] {
        Utils.tryWithSafeFailureCallback(throw blockFailure)(throw wrappedFatal)
      }
      assert(thrownWrapped eq blockFailure)
      assert(thrownWrapped.getSuppressed.toSeq === Seq(wrappedFatal))
    } finally {
      SparkEnv.set(previous)
    }
  }

  // An appender that fails to log the callback error that tryWithSafeFailureCallback suppresses.
  private def failingCallbackLogAppender(logging: Throwable): AbstractAppender = {
    new AbstractAppender("failingAppender", null, null, false, Property.EMPTY_ARRAY) {
      override def append(event: LogEvent): Unit = {
        if (event.getMessage.getFormattedMessage.contains("Suppressing exception in failure")) {
          throw logging
        }
      }
    }
  }

  test("tryWithSafeFailureCallback preserves the original error if logging fails") {
    val original = new IllegalStateException("block failed")
    val cleanup = new IllegalStateException("cleanup failed")
    val logging = new IllegalStateException("logging failed")
    withLogAppender(failingCallbackLogAppender(logging), level = Some(Level.WARN)) {
      val thrown = intercept[IllegalStateException] {
        Utils.tryWithSafeFailureCallback(throw original)(throw cleanup)
      }
      assert(thrown eq original)
      assert(thrown.getSuppressed.contains(cleanup))
      assert(thrown.getSuppressed.exists(e => (e eq logging) || e.getCause == logging))
    }
  }

  test("SPARK-62048: tryWithSafeFailureCallback preserves a fatal logging error") {
    val original = new IllegalStateException("block failed")
    val cleanup = new IllegalStateException("cleanup failed")
    val logging = new OutOfMemoryError("logging failed")
    withLogAppender(failingCallbackLogAppender(logging), level = Some(Level.WARN)) {
      val thrown = intercept[Throwable] {
        Utils.tryWithSafeFailureCallback(throw original)(throw cleanup)
      }
      // Log4j may wrap the appender's error, so check it as the executor does.
      assert((thrown eq logging) || (thrown.getCause eq logging))
      assert(Executor.isFatalError(thrown, 5))
      assert(thrown.getSuppressed.toSeq === Seq(original))
      assert(original.getSuppressed.toSeq === Seq(cleanup))
    }
  }

  test("load extensions") {
    val extensions = Seq(
      classOf[SimpleExtension],
      classOf[ExtensionWithConf],
      classOf[UnregisterableExtension]).map(_.getName())

    val conf = new SparkConf(false)
    val instances = Utils.loadExtensions(classOf[Object], extensions, conf)
    assert(instances.size === 2)
    assert(instances.count(_.isInstanceOf[SimpleExtension]) === 1)

    val extWithConf = instances.find(_.isInstanceOf[ExtensionWithConf])
      .map(_.asInstanceOf[ExtensionWithConf])
      .get
    assert(extWithConf.conf eq conf)

    class NestedExtension { }

    val invalid = Seq(classOf[NestedExtension].getName())
    intercept[SparkException] {
      Utils.loadExtensions(classOf[Object], invalid, conf)
    }

    val error = Seq(classOf[ExtensionWithError].getName())
    intercept[IllegalArgumentException] {
      Utils.loadExtensions(classOf[Object], error, conf)
    }

    val wrongType = Seq(classOf[ListenerImpl].getName())
    intercept[IllegalArgumentException] {
      Utils.loadExtensions(classOf[Seq[_]], wrongType, conf)
    }
  }

  test("check Kubernetes master URL") {
    val k8sMasterURLHttps = Utils.checkAndGetK8sMasterUrl("k8s://https://host:port")
    assert(k8sMasterURLHttps === "k8s://https://host:port")

    val k8sMasterURLHttp = Utils.checkAndGetK8sMasterUrl("k8s://http://host:port")
    assert(k8sMasterURLHttp === "k8s://http://host:port")

    val k8sMasterURLWithoutScheme = Utils.checkAndGetK8sMasterUrl("k8s://127.0.0.1:8443")
    assert(k8sMasterURLWithoutScheme === "k8s://https://127.0.0.1:8443")

    val k8sMasterURLWithoutScheme2 = Utils.checkAndGetK8sMasterUrl("k8s://127.0.0.1")
    assert(k8sMasterURLWithoutScheme2 === "k8s://https://127.0.0.1")

    intercept[IllegalArgumentException] {
      Utils.checkAndGetK8sMasterUrl("k8s:https://host:port")
    }

    intercept[IllegalArgumentException] {
      Utils.checkAndGetK8sMasterUrl("k8s://foo://host:port")
    }

    intercept[IllegalArgumentException] {
      Utils.checkAndGetK8sMasterUrl("k8s:///https://host:port")
    }
  }

  test("stringHalfWidth") {
    // scalastyle:off nonascii
    assert(Utils.stringHalfWidth(null) == 0)
    assert(Utils.stringHalfWidth("") == 0)
    assert(Utils.stringHalfWidth("ab c") == 4)
    assert(Utils.stringHalfWidth("1098") == 4)
    assert(Utils.stringHalfWidth("mø") == 2)
    assert(Utils.stringHalfWidth("γύρ") == 3)
    assert(Utils.stringHalfWidth("pê") == 2)
    assert(Utils.stringHalfWidth("ー") == 2)
    assert(Utils.stringHalfWidth("测") == 2)
    assert(Utils.stringHalfWidth("か") == 2)
    assert(Utils.stringHalfWidth("걸") == 2)
    assert(Utils.stringHalfWidth("à") == 1)
    assert(Utils.stringHalfWidth("焼") == 2)
    assert(Utils.stringHalfWidth("羍む") == 4)
    assert(Utils.stringHalfWidth("뺭ᾘ") == 3)
    assert(Utils.stringHalfWidth("\u0967\u0968\u0969") == 3)
    // scalastyle:on nonascii
  }

  test("trimExceptCRLF standalone") {
    val crlfSet = Set("\r", "\n")
    val nonPrintableButCRLF = (0 to 32).map(_.toChar.toString).toSet -- crlfSet

    // identity for CRLF
    crlfSet.foreach { s => Utils.trimExceptCRLF(s) === s }

    // empty for other non-printables
    nonPrintableButCRLF.foreach { s => assert(Utils.trimExceptCRLF(s) === "") }

    // identity for a printable string
    assert(Utils.trimExceptCRLF("a") === "a")

    // identity for strings with CRLF
    crlfSet.foreach { s =>
      assert(Utils.trimExceptCRLF(s"${s}a") === s"${s}a")
      assert(Utils.trimExceptCRLF(s"a${s}") === s"a${s}")
      assert(Utils.trimExceptCRLF(s"b${s}b") === s"b${s}b")
    }

    // trim nonPrintableButCRLF except when inside a string
    nonPrintableButCRLF.foreach { s =>
      assert(Utils.trimExceptCRLF(s"${s}a") === "a")
      assert(Utils.trimExceptCRLF(s"a${s}") === "a")
      assert(Utils.trimExceptCRLF(s"b${s}b") === s"b${s}b")
    }
  }

  test("pathsToMetadata") {
    val paths = (0 to 4).map(i => new Path(s"path$i"))
    assert(Utils.buildLocationMetadata(paths, 10) == "(5 paths)[...]")
    // 11 is the minimum threshold to print at least one path
    assert(Utils.buildLocationMetadata(paths, 11) == "(5 paths)[path0, ...]")
    // 11 + 5 + 2 = 18 is the minimum threshold to print two paths
    assert(Utils.buildLocationMetadata(paths, 18) == "(5 paths)[path0, path1, ...]")
  }

  test("SPARK-58748: wildcard IPv4 and IPv6 bind addresses are not advertised driver addresses") {
    Seq("0.0.0.0", "::", "[::]", "0:0:0:0:0:0:0:0").foreach { address =>
      assert(Utils.isAnyLocalAddress(address), s"$address should be a wildcard address")
    }
    Seq("10.129.36.37", "::1", "[::1]", "2001:db8::1", "localhost").foreach { address =>
      assert(!Utils.isAnyLocalAddress(address), s"$address should not be a wildcard address")
    }
  }

  test("checkHost supports both IPV4 and IPV6") {
    // IPV4 ips
    Utils.checkHost("0.0.0.0")
    var e: AssertionError = intercept[AssertionError] {
      Utils.checkHost("0.0.0.0:0")
    }
    assert(e.getMessage.contains("Expected hostname or IP but got 0.0.0.0:0"))
    e = intercept[AssertionError] {
      Utils.checkHost("0.0.0.0:")
    }
    assert(e.getMessage.contains("Expected hostname or IP but got 0.0.0.0:"))
    // IPV6 ips
    Utils.checkHost("[::1]")
    e = intercept[AssertionError] {
      Utils.checkHost("[::1]:0")
    }
    assert(e.getMessage.contains("Expected hostname or IPv6 IP enclosed in [] but got [::1]:0"))
    e = intercept[AssertionError] {
      Utils.checkHost("[::1]:")
    }
    assert(e.getMessage.contains("Expected hostname or IPv6 IP enclosed in [] but got [::1]:"))
    // hostname
    Utils.checkHost("localhost")
    e = intercept[AssertionError] {
      Utils.checkHost("localhost:0")
    }
    assert(e.getMessage.contains("Expected hostname or IP but got localhost:0"))
    e = intercept[AssertionError] {
      Utils.checkHost("localhost:")
    }
    assert(e.getMessage.contains("Expected hostname or IP but got localhost:"))
  }

  test("checkHostPort support IPV6 and IPV4") {
    // IPV4 ips
    Utils.checkHostPort("0.0.0.0:0")
    var e: AssertionError = intercept[AssertionError] {
      Utils.checkHostPort("0.0.0.0")
    }
    assert(e.getMessage.contains("Expected host and port but got 0.0.0.0"))

    // IPV6 ips
    Utils.checkHostPort("[::1]:0")
    e = intercept[AssertionError] {
      Utils.checkHostPort("[::1]")
    }
    assert(e.getMessage.contains("Expected host and port but got [::1]"))

    // hostname
    Utils.checkHostPort("localhost:0")
    e = intercept[AssertionError] {
      Utils.checkHostPort("localhost")
    }
    assert(e.getMessage.contains("Expected host and port but got localhost"))
  }

  test("parseHostPort support IPV6 and IPV4") {
    // IPV4 ips
    var hostnamePort = Utils.parseHostPort("0.0.0.0:80")
    assert(hostnamePort._1.equals("0.0.0.0"))
    assert(hostnamePort._2 === 80)

    hostnamePort = Utils.parseHostPort("0.0.0.0")
    assert(hostnamePort._1.equals("0.0.0.0"))
    assert(hostnamePort._2 === 0)

    hostnamePort = Utils.parseHostPort("0.0.0.0:")
    assert(hostnamePort._1.equals("0.0.0.0"))
    assert(hostnamePort._2 === 0)

    // IPV6 ips
    hostnamePort = Utils.parseHostPort("[::1]:80")
    assert(hostnamePort._1.equals("[::1]"))
    assert(hostnamePort._2 === 80)

    hostnamePort = Utils.parseHostPort("[::1]")
    assert(hostnamePort._1.equals("[::1]"))
    assert(hostnamePort._2 === 0)

    hostnamePort = Utils.parseHostPort("[::1]:")
    assert(hostnamePort._1.equals("[::1]"))
    assert(hostnamePort._2 === 0)

    // hostname
    hostnamePort = Utils.parseHostPort("localhost:80")
    assert(hostnamePort._1.equals("localhost"))
    assert(hostnamePort._2 === 80)

    hostnamePort = Utils.parseHostPort("localhost")
    assert(hostnamePort._1.equals("localhost"))
    assert(hostnamePort._2 === 0)

    hostnamePort = Utils.parseHostPort("localhost:")
    assert(hostnamePort._1.equals("localhost"))
    assert(hostnamePort._2 === 0)
  }

  test("executorOffHeapMemorySizeAsMb when MEMORY_OFFHEAP_ENABLED is false") {
    val executorOffHeapMemory = Utils.executorOffHeapMemorySizeAsMb(new SparkConf())
    assert(executorOffHeapMemory == 0)
  }

  test("executorOffHeapMemorySizeAsMb when MEMORY_OFFHEAP_ENABLED is true") {
    val offHeapMemoryInMB = 50
    val offHeapMemory: Long = offHeapMemoryInMB * 1024 * 1024
    val sparkConf = new SparkConf()
      .set(MEMORY_OFFHEAP_ENABLED, true)
      .set(MEMORY_OFFHEAP_SIZE, offHeapMemory)
    val executorOffHeapMemory = Utils.executorOffHeapMemorySizeAsMb(sparkConf)
    assert(executorOffHeapMemory == offHeapMemoryInMB)
  }

  test("executorMemoryOverhead when MEMORY_OFFHEAP_ENABLED is true, " +
    "but MEMORY_OFFHEAP_SIZE not config scene") {
    val sparkConf = new SparkConf()
      .set(MEMORY_OFFHEAP_ENABLED, true)
    val expected =
      s"${MEMORY_OFFHEAP_SIZE.key} must be at least 1MiB when ${MEMORY_OFFHEAP_ENABLED.key} == true"
    val message = intercept[IllegalArgumentException] {
      Utils.executorOffHeapMemorySizeAsMb(sparkConf)
    }.getMessage
    assert(message.contains(expected))
  }

  test("isPushBasedShuffleEnabled when PUSH_BASED_SHUFFLE_ENABLED " +
    "and SHUFFLE_SERVICE_ENABLED are both set to true in YARN mode with maxAttempts set to 1") {
    val conf = new SparkConf()
    assert(Utils.isPushBasedShuffleEnabled(conf, isDriver = true) === false)
    conf.set(PUSH_BASED_SHUFFLE_ENABLED, true)
    conf.set(IS_TESTING, false)
    assert(Utils.isPushBasedShuffleEnabled(
      conf, isDriver = false, checkSerializer = false) === false)
    conf.set(SHUFFLE_SERVICE_ENABLED, true)
    conf.set(SparkLauncher.SPARK_MASTER, "yarn")
    conf.set("spark.yarn.maxAppAttempts", "1")
    conf.set(SERIALIZER, "org.apache.spark.serializer.KryoSerializer")
    assert(Utils.isPushBasedShuffleEnabled(conf, isDriver = true) === true)
    conf.set("spark.yarn.maxAppAttempts", "2")
    assert(Utils.isPushBasedShuffleEnabled(
      conf, isDriver = false, checkSerializer = false) === true)
    conf.set(IO_ENCRYPTION_ENABLED, true)
    assert(Utils.isPushBasedShuffleEnabled(conf, isDriver = true) === false)
    conf.set(IO_ENCRYPTION_ENABLED, false)
    assert(Utils.isPushBasedShuffleEnabled(
      conf, isDriver = false, checkSerializer = false) === true)
    conf.set(SERIALIZER, "org.apache.spark.serializer.JavaSerializer")
    assert(Utils.isPushBasedShuffleEnabled(conf, isDriver = true) === false)
  }


  private def throwException(): String = {
    throw new Exception("test")
  }

  private def callDoTry(): Try[String] = {
    Utils.doTryWithCallerStacktrace {
      throwException()
    }
  }

  private def callGetTry(t: Try[String]): String = {
    Utils.getTryWithCallerStacktrace(t)
  }

  private def callGetTryAgain(t: Try[String]): String = {
    Utils.getTryWithCallerStacktrace(t, isFirstAccess = false)
  }

  test("doTryWithCallerStacktrace and getTryWithCallerStacktrace") {
    val t = callDoTry()

    val e1 = intercept[Exception] {
      callGetTry(t)
    }
    // Uncomment for manual inspection
    // e1.printStackTrace()
    // Example:
    // java.lang.Exception: test
    //   at org.apache.spark.util.UtilsSuite.throwException(UtilsSuite.scala:1640)
    //   at org.apache.spark.util.UtilsSuite.$anonfun$callDoTry$1(UtilsSuite.scala:1645)
    //   at scala.util.Try$.apply(Try.scala:213)
    //   at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1586)
    //   at org.apache.spark.util.Utils$.getTryWithCallerStacktrace(Utils.scala:1639)
    //   at org.apache.spark.util.UtilsSuite.callGetTry(UtilsSuite.scala:1650)
    //   at org.apache.spark.util.UtilsSuite.$anonfun$new$165(UtilsSuite.scala:1661)
    // <- callGetTry is seen as calling getTryWithCallerStacktrace

    val st1 = e1.getStackTrace
    // throwException should be on the stack trace
    assert(st1.exists(_.getMethodName == "throwException"))
    // callDoTry shouldn't be on the stack trace, but callGetTry should be.
    assert(!st1.exists(_.getMethodName == "callDoTry"))
    assert(st1.exists(_.getMethodName == "callGetTry"))

    // First access (isFirstAccess = true by default) - no suppressed exception
    assert(!e1.getSuppressed.exists(_.isInstanceOf[Utils.OriginalTryStackTraceException]))

    val e2 = intercept[Exception] {
      callGetTryAgain(t)
    }
    // Uncomment for manual inspection
    // e2.printStackTrace()
    // Example:
    // java.lang.Exception: test
    //   at org.apache.spark.util.UtilsSuite.throwException(UtilsSuite.scala:1640)
    //   at org.apache.spark.util.UtilsSuite.$anonfun$callDoTry$1(UtilsSuite.scala:1645)
    //   at scala.util.Try$.apply(Try.scala:213)
    //   at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1586)
    //   at org.apache.spark.util.Utils$.getTryWithCallerStacktrace(Utils.scala:1639)
    //   at org.apache.spark.util.UtilsSuite.callGetTryAgain(UtilsSuite.scala:1654)
    //   at org.apache.spark.util.UtilsSuite.$anonfun$new$165(UtilsSuite.scala:1711)
    // <- callGetTryAgain is seen as calling getTryWithCallerStacktrace

    val st2 = e2.getStackTrace
    // throwException should be on the stack trace
    assert(st2.exists(_.getMethodName == "throwException"))
    // callDoTry shouldn't be on the stack trace, but callGetTryAgain should be.
    assert(!st2.exists(_.getMethodName == "callDoTry"))
    assert(st2.exists(_.getMethodName == "callGetTryAgain"))
    // callGetTry that we called before shouldn't be on the stack trace.
    assert(!st2.exists(_.getMethodName == "callGetTry"))

    // Second access (isFirstAccess = false) - suppressed exception should be added.
    // The original stack trace with callDoTry should be in the suppressed exceptions.
    // Example:
    // scalastyle:off line.size.limit
    // Suppressed: org.apache.spark.util.Utils$OriginalTryStackTraceException: Full stacktrace of original doTryWithCallerStacktrace caller
    //   at org.apache.spark.util.UtilsSuite.throwException(UtilsSuite.scala:1640)
    //   at org.apache.spark.util.UtilsSuite.$anonfun$callDoTry$1(UtilsSuite.scala:1645)
    //   at scala.util.Try$.apply(Try.scala:213)
    //   at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1586)
    //   at org.apache.spark.util.UtilsSuite.callDoTry(UtilsSuite.scala:1645)
    //   at org.apache.spark.util.UtilsSuite.$anonfun$new$165(UtilsSuite.scala:1658)
    //   ... 56 more
    // scalastyle:on line.size.limit
    val origSt = e2.getSuppressed.find(_.isInstanceOf[Utils.OriginalTryStackTraceException])
    assert(origSt.isDefined, "Suppressed exception should be added on subsequent access")
    assert(origSt.get.getStackTrace.exists(_.getMethodName == "throwException"))
    assert(origSt.get.getStackTrace.exists(_.getMethodName == "callDoTry"))

    // Unfortunately, this utility is not able to clone the exception, but modifies it in place,
    // so now e1 is also pointing to "callGetTryAgain" instead of "callGetTry".
    val st1Again = e1.getStackTrace
    assert(st1Again.exists(_.getMethodName == "callGetTryAgain"))
    assert(!st1Again.exists(_.getMethodName == "callGetTry"))
  }

  private def callGetTryFromNested(t: Try[String]): String = {
    Utils.getTryWithCallerStacktrace(t)
  }

  private def callDoTryNested(): Try[String] = {
    Utils.doTryWithCallerStacktrace {
      val t = callDoTry()
      val e = intercept[Exception] {
        callGetTryFromNested(t)
      }

      // Uncomment for manual inspection
      //
      // println("\nIntercepted in callDoTryNested:")
      // e.printStackTrace()
      //
      // scalastyle:off line.size.limit
      // java.lang.Exception: test
      //  at org.apache.spark.util.UtilsSuite.throwException(UtilsSuite.scala:1529)
      //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTry$1(UtilsSuite.scala:1534)
      //  at scala.util.Try$.apply(Try.scala:217)
      //  at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1377)
      //  at org.apache.spark.util.Utils$.getTryWithCallerStacktrace(Utils.scala:1438)
      // ----> at org.apache.spark.util.UtilsSuite.callGetTryFromNested(UtilsSuite.scala:1626) <---- STITCHED.
      //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTryNested$2(UtilsSuite.scala:1633)
      //  at org.scalatest.Assertions.intercept(Assertions.scala:749)
      //  at org.scalatest.Assertions.intercept$(Assertions.scala:746)
      //  at org.scalatest.funsuite.AnyFunSuite.intercept(AnyFunSuite.scala:1564)
      //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTryNested$1(UtilsSuite.scala:1632)
      //  at scala.util.Try$.apply(Try.scala:217)
      //  at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1377)
      //  at org.apache.spark.util.UtilsSuite.callDoTryNested(UtilsSuite.scala:1630)
      //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTryNestedNested$1(UtilsSuite.scala:1655)
      //  at scala.util.Try$.apply(Try.scala:217)
      //  at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1377)
      //  at org.apache.spark.util.UtilsSuite.callDoTryNestedNested(UtilsSuite.scala:1654)
      //  at org.apache.spark.util.UtilsSuite.$anonfun$new$172(UtilsSuite.scala:1674)
      // ...
      // scalastyle:on line.size.limit

      assert(e.getStackTrace.exists(_.getMethodName == "callGetTryFromNested"))
      assert(!e.getStackTrace.exists(_.getMethodName == "callGetTryFromNestedNested"))
      assert(!e.getStackTrace.exists(_.getMethodName == "callGetTry"))
      // No suppressed exception - the wrapper is used internally only
      assert(e.getSuppressed.length == 0)

      Utils.getTryWithCallerStacktrace(t)
    }
  }

  private def callGetTryFromNestedNested(t: Try[String]): String = {
    Utils.getTryWithCallerStacktrace(t)
  }

  private def callDoTryNestedNested(): Try[String] = {
    Utils.doTryWithCallerStacktrace {
      val t = callDoTryNested()
      val e = intercept[Exception] {
        callGetTryFromNestedNested(t)
      }

      // Uncomment for manual inspection
      //
      // println("\nIntercepted in callDoTryNestedNested:")
      // e.printStackTrace()
      //
      // scalastyle:off line.size.limit
      // java.lang.Exception: test
      //  at org.apache.spark.util.UtilsSuite.throwException(UtilsSuite.scala:1529)
      //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTry$1(UtilsSuite.scala:1534)
      //  at scala.util.Try$.apply(Try.scala:217)
      //  at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1377)
      //  at org.apache.spark.util.UtilsSuite.callDoTry(UtilsSuite.scala:1534)
      //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTryNested$1(UtilsSuite.scala:1631)
      //  at scala.util.Try$.apply(Try.scala:217)
      //  at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1377)
      //  at org.apache.spark.util.Utils$.getTryWithCallerStacktrace(Utils.scala:1438)
      // ----> at org.apache.spark.util.UtilsSuite.callGetTryFromNestedNested(UtilsSuite.scala:1650) <---- STITCHED.
      //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTryNestedNested$2(UtilsSuite.scala:1657)
      //  at org.scalatest.Assertions.intercept(Assertions.scala:749)
      //  at org.scalatest.Assertions.intercept$(Assertions.scala:746)
      //  at org.scalatest.funsuite.AnyFunSuite.intercept(AnyFunSuite.scala:1564)
      //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTryNestedNested$1(UtilsSuite.scala:1656)
      //  at scala.util.Try$.apply(Try.scala:217)
      //  at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1377)
      //  at org.apache.spark.util.UtilsSuite.callDoTryNestedNested(UtilsSuite.scala:1654)
      //  at org.apache.spark.util.UtilsSuite.$anonfun$new$172(UtilsSuite.scala:1674)
      // scalastyle:on line.size.limit

      assert(e.getStackTrace.exists(_.getMethodName == "callGetTryFromNestedNested"))
      assert(!e.getStackTrace.exists(_.getMethodName == "callGetTryFromNested"))
      assert(!e.getStackTrace.exists(_.getMethodName == "callGetTry"))
      // No suppressed exception - the wrapper is used internally only
      assert(e.getSuppressed.length == 0)

      Utils.getTryWithCallerStacktrace(t)
    }
  }

  test("nested doTryWithCallerStacktrace and getTryWithCallerStacktrace") {
    val t = callDoTryNestedNested()

    val e = intercept[Exception] {
      callGetTry(t)
    }

    // Uncomment for manual inspection
    //
    // println("\nIntercepted in test:")
    // e.printStackTrace()
    //
    // scalastyle:off line.size.limit
    // java.lang.Exception: test
    //  at org.apache.spark.util.UtilsSuite.throwException(UtilsSuite.scala:1529)
    //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTry$1(UtilsSuite.scala:1534)
    //  at scala.util.Try$.apply(Try.scala:217)
    //  at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1377)
    //  at org.apache.spark.util.UtilsSuite.callDoTry(UtilsSuite.scala:1534)
    //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTryNested$1(UtilsSuite.scala:1631)
    //  at scala.util.Try$.apply(Try.scala:217)
    //  at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1377)
    //  at org.apache.spark.util.UtilsSuite.callDoTryNested(UtilsSuite.scala:1630)
    //  at org.apache.spark.util.UtilsSuite.$anonfun$callDoTryNestedNested$1(UtilsSuite.scala:1655)
    //  at scala.util.Try$.apply(Try.scala:217)
    //  at org.apache.spark.util.Utils$.doTryWithCallerStacktrace(Utils.scala:1377)
    //  at org.apache.spark.util.Utils$.getTryWithCallerStacktrace(Utils.scala:1438)
    // ---->  at org.apache.spark.util.UtilsSuite.callGetTry(UtilsSuite.scala:1539) <---- STITCHED.
    //  at org.apache.spark.util.UtilsSuite.$anonfun$new$173(UtilsSuite.scala:1677)
    //  at org.scalatest.Assertions.intercept(Assertions.scala:749)
    //  at org.scalatest.Assertions.intercept$(Assertions.scala:746)
    //  at org.scalatest.funsuite.AnyFunSuite.intercept(AnyFunSuite.scala:1564)
    //  at org.apache.spark.util.UtilsSuite.$anonfun$new$172(UtilsSuite.scala:1676)
    // scalastyle:on line.size.limit

    assert(e.getStackTrace.exists(_.getMethodName == "callGetTry"))
    assert(!e.getStackTrace.exists(_.getMethodName == "callGetTryFromNested"))
    assert(!e.getStackTrace.exists(_.getMethodName == "callGetTryFromNestedNested"))
    // No suppressed exception - the wrapper is used internally only
    assert(e.getSuppressed.length == 0)
  }

  test("unzipFilesFromInputStream") {
    withTempDir { dir =>
      val baos = new ByteArrayOutputStream()
      val zout = new ZipOutputStream(baos)
      Seq("file1.txt" -> "hello", "file2.txt" -> "world").foreach { case (name, content) =>
        zout.putNextEntry(new ZipEntry(name))
        zout.write(content.getBytes(UTF_8))
        zout.closeEntry()
      }
      zout.close()

      val extracted = Utils.unzipFilesFromInputStream(
        new ByteArrayInputStream(baos.toByteArray), dir)
      assert(extracted.map(_.getName).toSet === Set("file1.txt", "file2.txt"))
      assert(new String(Files.readAllBytes(new File(dir, "file1.txt").toPath), UTF_8) === "hello")
      assert(new String(Files.readAllBytes(new File(dir, "file2.txt").toPath), UTF_8) === "world")
    }
  }

  test("SPARK-48290: nthSmallest returns the same elements as sorting") {
    val inputs = Seq(
      Array(1L),
      Array(2L, 1L),
      Array(5L, 4L, 3L, 2L, 1L),
      Array(1L, 1L, 1L, 1L),
      Array.tabulate(1000)(i => i.toLong),
      Array.tabulate(1000)(i => (1000 - i).toLong),
      Array.tabulate(1000)(_ => 7L),
      Array.tabulate(1000)(i => math.min(i, 999 - i).toLong),
      Array.fill(1000)(Random.nextLong()))
    inputs.foreach { input =>
      val expected = input.sorted
      for (n <- input.indices) {
        assert(Utils.nthSmallest(input.clone(), n) === expected(n))
      }
    }
  }

  test("SPARK-48290: nthSmallest is not quadratic on an organ pipe distribution") {
    // Sizes that rise and then fall defeat any fixed pivot choice, so a plain quickselect needs
    // more than 10^11 comparisons for these selections and does not finish in any reasonable
    // time. Sorting the range still under consideration keeps each selection in the millisecond
    // range, so the time limit only has to be generous enough to be free of flakiness.
    val length = 1 << 20
    val input = Array.tabulate(length)(i => math.min(i, length - 1 - i).toLong)
    val expected = input.sorted
    failAfter(60.seconds) {
      Seq(0, 1, length / 2 - 1, length / 2, length - 100, length - 1).foreach { n =>
        assert(Utils.nthSmallest(input.clone(), n) === expected(n))
      }
    }
  }

  test("SPARK-48290: nthSmallest partitions the array around the returned element") {
    // nthSmallest reorders the array in place and documents that no element before index n is
    // larger and none after it is smaller than the returned value. Callers are allowed to rely on
    // that much of the ordering, so pin it here rather than only the returned value.
    val inputs = Seq(
      Array.tabulate(1000)(i => i.toLong),
      Array.tabulate(1000)(i => (1000 - i).toLong),
      Array.tabulate(1000)(i => math.min(i, 999 - i).toLong),
      Array.tabulate(1000)(i => (i % 7).toLong),
      Array.fill(1000)(Random.nextLong()))
    inputs.foreach { input =>
      Seq(0, 1, 17, 500, 900, 998, 999).foreach { n =>
        val sizes = input.clone()
        val nth = Utils.nthSmallest(sizes, n)
        assert(sizes(n) === nth)
        assert(sizes.take(n).forall(_ <= nth), "no element below index n may be larger")
        assert(sizes.drop(n + 1).forall(_ >= nth), "no element above index n may be smaller")
      }
    }
  }

  test("SPARK-48290: nthSmallest rejects an out of range index") {
    intercept[IllegalArgumentException](Utils.nthSmallest(Array(1L, 2L), -1))
    intercept[IllegalArgumentException](Utils.nthSmallest(Array(1L, 2L), 2))
    intercept[IllegalArgumentException](Utils.nthSmallest(Array.empty[Long], 0))
  }

  test("SPARK-48290: medianInPlace agrees with median") {
    val inputs = Seq(
      Array(1L),
      Array(2L, 1L),
      Array(0L, 0L, 0L),
      Array(5L, 4L, 3L, 2L, 1L),
      Array.tabulate(999)(i => i.toLong),
      Array.fill(1000)(Random.nextLong().abs))
    inputs.foreach { input =>
      assert(Utils.medianInPlace(input.clone()) === Utils.median(input, false))
    }
  }

  test("SPARK-61322: isJavaArraySizeLimitExceeded distinguishes array-size limits from heap " +
    "exhaustion") {
    Seq(
      "Required array length 2147483639 + 626 is too large",
      "Requested array size exceeds VM limit"
    ).foreach { message =>
      assert(Utils.isJavaArraySizeLimitExceeded(new OutOfMemoryError(message)))
    }
    assert(!Utils.isJavaArraySizeLimitExceeded(new OutOfMemoryError("Java heap space")))
    assert(!Utils.isJavaArraySizeLimitExceeded(new OutOfMemoryError()))
    assert(!Utils.isJavaArraySizeLimitExceeded(
      new RuntimeException("Requested array size exceeds VM limit")))
  }
}

private class SimpleExtension

private class ExtensionWithConf(val conf: SparkConf)

private class UnregisterableExtension {

  throw new UnsupportedOperationException()

}

private class ExtensionWithError {

  throw new IllegalArgumentException()

}

private class ListenerImpl extends SparkListener
