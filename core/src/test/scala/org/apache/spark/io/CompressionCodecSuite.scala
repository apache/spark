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

package org.apache.spark.io

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, IOException, OutputStream}
import java.util.Locale

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.{SparkConf, SparkFunSuite, SparkIllegalArgumentException}
import org.apache.spark.internal.config.{IO_COMPRESSION_CODEC, IO_COMPRESSION_LZF_PARALLEL, IO_COMPRESSION_ZSTD_BUFFERPOOL_ENABLED, IO_COMPRESSION_ZSTD_BUFFERSIZE}
import org.apache.spark.unsafe.array.ByteArrayMethods
import org.apache.spark.util.Utils

class CompressionCodecSuite extends SparkFunSuite {
  val conf = new SparkConf(false)

  def testCodec(codec: CompressionCodec): Unit = {
    // Write 1000 integers to the output stream, compressed.
    val outputStream = new ByteArrayOutputStream()
    val out = codec.compressedOutputStream(outputStream)
    for (i <- 1 until 1000) {
      out.write(i % 256)
    }
    out.close()

    // Read the 1000 integers back.
    val inputStream = new ByteArrayInputStream(outputStream.toByteArray)
    val in = codec.compressedInputStream(inputStream)
    for (i <- 1 until 1000) {
      assert(in.read() === i % 256)
    }
    in.close()
  }

  test("default compression codec") {
    val codec = CompressionCodec.createCodec(conf)
    assert(codec.getClass.getName ===
      CompressionCodec.shortCompressionCodecNames(
        IO_COMPRESSION_CODEC.defaultValueString))
    testCodec(codec)
  }

  test("lz4 compression codec") {
    val codec = CompressionCodec.createCodec(conf, classOf[LZ4CompressionCodec].getName)
    assert(codec.getClass === classOf[LZ4CompressionCodec])
    testCodec(codec)
  }

  test("lz4 compression codec short form") {
    val codec = CompressionCodec.createCodec(conf, CompressionCodec.LZ4)
    assert(codec.getClass === classOf[LZ4CompressionCodec])
    testCodec(codec)
  }

  test("lz4 supports concatenation of serialized streams") {
    val codec = CompressionCodec.createCodec(conf, classOf[LZ4CompressionCodec].getName)
    assert(codec.getClass === classOf[LZ4CompressionCodec])
    testConcatenationOfSerializedStreams(codec)
  }

  test("lzf compression codec") {
    val codec = CompressionCodec.createCodec(conf, classOf[LZFCompressionCodec].getName)
    assert(codec.getClass === classOf[LZFCompressionCodec])
    testCodec(codec)
  }

  test("lzf compression codec short form") {
    val codec = CompressionCodec.createCodec(conf, CompressionCodec.LZF)
    assert(codec.getClass === classOf[LZFCompressionCodec])
    testCodec(codec)
  }

  test("lzf supports concatenation of serialized streams") {
    val codec = CompressionCodec.createCodec(conf, classOf[LZFCompressionCodec].getName)
    assert(codec.getClass === classOf[LZFCompressionCodec])
    testConcatenationOfSerializedStreams(codec)
  }

  test("SPARK-62048: only the parallel lzf output stream is failure-guarded") {
    Seq(true, false).foreach { parallel =>
      val codec = new LZFCompressionCodec(conf.clone.set(IO_COMPRESSION_LZF_PARALLEL, parallel))
      val out = codec.compressedOutputStream(new ByteArrayOutputStream())
      try {
        assert(out.isInstanceOf[FailureGuardedLZFOutputStream] === parallel)
      } finally {
        out.close()
      }
      testCodec(codec)
      testConcatenationOfSerializedStreams(codec)
    }
  }

  test("SPARK-62048: parallel lzf output stream is not used again after a failure") {
    // Stands in for PLZFOutputStream, whose write fails when it is interrupted while waiting
    // for a free buffer. Records every call made after that failure.
    val failure = new RuntimeException(new InterruptedException("interrupted"))
    val callsAfterFailure = ArrayBuffer[String]()
    val inner = new OutputStream {
      private var failed = false
      private def call(name: String): Unit = {
        if (failed) {
          callsAfterFailure += name
        } else {
          failed = true
          throw failure
        }
      }
      override def write(b: Int): Unit = call("write")
      override def write(b: Array[Byte], off: Int, len: Int): Unit = call("write")
      override def flush(): Unit = call("flush")
      override def close(): Unit = call("close")
    }
    var sinkCloseCalls = 0
    val sink = new ByteArrayOutputStream() {
      override def close(): Unit = sinkCloseCalls += 1
    }
    val out = new FailureGuardedLZFOutputStream(inner, sink)
    val thrown = intercept[RuntimeException](out.write(new Array[Byte](16), 0, 16))
    assert(thrown eq failure)
    // MemoryStore cleanup closes the serializer, which flushes into this stream, and then
    // closes the compression stream directly.
    intercept[IOException](out.write(1))
    intercept[IOException](out.write(new Array[Byte](16), 0, 16))
    intercept[IOException](out.flush())
    out.close()
    out.close()
    assert(callsAfterFailure.isEmpty)
    // The stream the codec writes to is still closed, once.
    assert(sinkCloseCalls === 1)
  }

  test("SPARK-62048: parallel lzf output stream is not used again after a fatal error") {
    val failure = new OutOfMemoryError("fatal write failure")
    var codecCloseCalls = 0
    // Stand in for PLZFOutputStream failing after submitting a buffer.
    val inner = new OutputStream {
      override def write(b: Int): Unit = throw failure
      override def close(): Unit = codecCloseCalls += 1
    }
    var sinkCloseCalls = 0
    val sink = new ByteArrayOutputStream() {
      override def close(): Unit = sinkCloseCalls += 1
    }
    val out = new FailureGuardedLZFOutputStream(inner, sink)
    assert(intercept[OutOfMemoryError](out.write(1)) eq failure)
    intercept[IOException](out.write(1))
    out.close()
    out.close()
    assert(codecCloseCalls === 0)
    assert(sinkCloseCalls === 1)
  }

  test("SPARK-62048: parallel lzf closes the codec after a non-interrupt failure") {
    val failures = Seq(
      new IOException("sink failed"),
      new RuntimeException(new IllegalStateException("not an interruption")),
      new IllegalStateException(new InterruptedException("not the buffer-pool exception")))
    failures.foreach { failure =>
      var closeCalls = 0
      // Stand in for PLZFOutputStream reporting a failure without losing its current buffer.
      val inner = new OutputStream {
        override def write(b: Int): Unit = throw failure
        override def close(): Unit = closeCalls += 1
      }
      val out = new FailureGuardedLZFOutputStream(inner, new ByteArrayOutputStream())
      assert(intercept[Exception](out.write(1)) eq failure)
      out.close()
      assert(closeCalls === 1)
    }
  }

  test("SPARK-62048: parallel lzf can retry a non-interrupt close failure") {
    val failure = new IOException("sink failed")
    var closeCalls = 0
    // A codec can report a write failure before close has shut down its executors.
    val inner = new OutputStream {
      override def write(b: Int): Unit = {}
      override def close(): Unit = {
        closeCalls += 1
        if (closeCalls == 1) throw failure
      }
    }
    val out = new FailureGuardedLZFOutputStream(inner, new ByteArrayOutputStream())
    assert(intercept[IOException](out.close()) eq failure)
    out.close()
    assert(closeCalls === 2)
  }

  test("SPARK-62048: parallel lzf output stream does not retry an interrupted close") {
    val failure = new RuntimeException(new InterruptedException("close interrupted"))
    var closeCalls = 0
    val inner = new OutputStream {
      override def write(b: Int): Unit = {}
      override def close(): Unit = {
        closeCalls += 1
        throw failure
      }
    }
    var sinkCloseCalls = 0
    val sink = new ByteArrayOutputStream() {
      override def close(): Unit = sinkCloseCalls += 1
    }
    val out = new FailureGuardedLZFOutputStream(inner, sink)
    out.write(1)
    assert(intercept[RuntimeException](out.close()) eq failure)
    out.close()
    out.close()
    assert(closeCalls === 1)
    assert(sinkCloseCalls === 1)
  }

  test("snappy compression codec") {
    val codec = CompressionCodec.createCodec(conf, classOf[SnappyCompressionCodec].getName)
    assert(codec.getClass === classOf[SnappyCompressionCodec])
    testCodec(codec)
  }

  test("snappy compression codec short form") {
    val codec = CompressionCodec.createCodec(conf, CompressionCodec.SNAPPY)
    assert(codec.getClass === classOf[SnappyCompressionCodec])
    testCodec(codec)
  }

  test("snappy supports concatenation of serialized streams") {
    val codec = CompressionCodec.createCodec(conf, classOf[SnappyCompressionCodec].getName)
    assert(codec.getClass === classOf[SnappyCompressionCodec])
    testConcatenationOfSerializedStreams(codec)
  }

  test("zstd compression codec") {
    Seq("true", "false").foreach { flag =>
      val conf = new SparkConf(false).set(IO_COMPRESSION_ZSTD_BUFFERPOOL_ENABLED.key, flag)
      val codec = CompressionCodec.createCodec(conf, classOf[ZStdCompressionCodec].getName)
      assert(codec.getClass === classOf[ZStdCompressionCodec])
      testCodec(codec)
    }
  }

  test("zstd compression codec short form") {
    val codec = CompressionCodec.createCodec(conf, CompressionCodec.ZSTD)
    assert(codec.getClass === classOf[ZStdCompressionCodec])
    testCodec(codec)
  }

  test("zstd supports concatenation of serialized zstd") {
    val codec = CompressionCodec.createCodec(conf, classOf[ZStdCompressionCodec].getName)
    assert(codec.getClass === classOf[ZStdCompressionCodec])
    testConcatenationOfSerializedStreams(codec)
  }

  test("SPARK-60432: zstd compression codec validates the buffer size") {
    val maxBufferSize = ByteArrayMethods.MAX_ROUNDED_ARRAY_LENGTH
    testCodec(new ZStdCompressionCodec(
      new SparkConf(false).set(IO_COMPRESSION_ZSTD_BUFFERSIZE.key, "1")))
    // The codec allocates the buffer per stream, so creating it with the upper bound is cheap.
    new ZStdCompressionCodec(
      new SparkConf(false).set(IO_COMPRESSION_ZSTD_BUFFERSIZE.key, maxBufferSize.toString))

    Seq(
      "0" -> "0b",
      "-1" -> "-1b",
      s"${maxBufferSize + 1}" -> s"${maxBufferSize + 1}b",
      "2g" -> "2147483648b",
      "4g" -> "4294967296b").foreach { case (bufferSize, confValue) =>
      val conf = new SparkConf(false).set(IO_COMPRESSION_ZSTD_BUFFERSIZE.key, bufferSize)
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          new ZStdCompressionCodec(conf)
        },
        condition = "INVALID_CONF_VALUE.REQUIREMENT",
        parameters = Map(
          "confName" -> IO_COMPRESSION_ZSTD_BUFFERSIZE.key,
          "confValue" -> confValue,
          "confRequirement" ->
            s"The buffer size must be positive and less than or equal to $maxBufferSize."))
    }
  }

  test("bad compression codec") {
    checkError(
      exception = intercept[SparkIllegalArgumentException] {
        CompressionCodec.createCodec(conf, "foobar")
      },
      condition = "CODEC_NOT_AVAILABLE.WITH_CONF_SUGGESTION",
      parameters = Map(
        "codecName" -> "foobar",
        "configKey" -> "\"spark.io.compression.codec\"",
        "configVal" -> "\"snappy\""
      )
    )
  }

  private def testConcatenationOfSerializedStreams(codec: CompressionCodec): Unit = {
    val bytes1: Array[Byte] = {
      val baos = new ByteArrayOutputStream()
      val out = codec.compressedOutputStream(baos)
      (0 to 64).foreach(out.write)
      out.close()
      baos.toByteArray
    }
    val bytes2: Array[Byte] = {
      val baos = new ByteArrayOutputStream()
      val out = codec.compressedOutputStream(baos)
      (65 to 127).foreach(out.write)
      out.close()
      baos.toByteArray
    }
    val concatenatedBytes = codec.compressedInputStream(new ByteArrayInputStream(bytes1 ++ bytes2))
    val decompressed: Array[Byte] = new Array[Byte](128)
    Utils.readFully(concatenatedBytes, decompressed, 0, decompressed.length)
    assert(decompressed.toSeq === (0 to 127))
  }

  test("SPARK-48506: CompressionCodec getShortName is case insensitive for short names") {
    CompressionCodec.shortCompressionCodecNames.foreach { case (shortName, codecClass) =>
      assert(CompressionCodec.getShortName(shortName) === shortName)
      assert(CompressionCodec.getShortName(shortName.toUpperCase(Locale.ROOT)) === shortName)
      assert(CompressionCodec.getShortName(codecClass) === shortName)
      checkError(
        exception = intercept[SparkIllegalArgumentException] {
          CompressionCodec.getShortName(codecClass.toUpperCase(Locale.ROOT))
        },
        condition = "CODEC_SHORT_NAME_NOT_FOUND",
        parameters = Map("codecName" -> codecClass.toUpperCase(Locale.ROOT)))
    }
  }
}
