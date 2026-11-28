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
package org.apache.spark.sql.execution.streaming

import java.io._
import java.nio.charset.StandardCharsets
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import scala.io.Source

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs._
import org.scalatest.concurrent.Eventually._
import org.scalatest.time.SpanSugar._

import org.apache.spark.{SparkConf, SparkException}
import org.apache.spark.io.CompressionCodec
import org.apache.spark.sql.execution.streaming.checkpointing._
import org.apache.spark.sql.execution.streaming.checkpointing.CheckpointFileManager.CancellableFSDataOutputStream
import org.apache.spark.sql.execution.streaming.state.{RecordType, StateStoreChangelogReaderFactory}
import org.apache.spark.sql.internal.SQLConf

/**
 * This inherits tests for the [[CheckpointFileManager]] from [[CheckpointFileManagerTests]].
 * It also adds specific test cases for the [[ChecksumCheckpointFileManager]] e.g. test cases
 * to detect corrupt files, non-sequential reads, backward-compatibility etc.
 */
abstract class ChecksumCheckpointFileManagerSuite extends CheckpointFileManagerTestsOnLocalFs {
  import ChecksumCheckpointFileManager._

  override protected def checkLeakingCrcFiles(path: Path): Unit = {
    // The local implementation of hadoop file system may create crc files (e.g .foo.crc).
    // This will validate that those crc files are not leaked (i.e. no orphan crc file).
    // Note that for cloud implementation of hadoop file system, crc files are not created.
    super.checkLeakingCrcFiles(path)

    // Now let's validate our own crc files to make sure no orphan.
    val files = new File(path.toString).listFiles().toSeq
      .filter(f => f.isFile).map(f => new Path(f.toPath.toUri))
    val checksumFiles = files
      // filter out hadoop crc files if present (e.g .foo.crc)
      .filterNot(p => p.getName.startsWith(".") && p.getName.endsWith(".crc"))
      .filter(isChecksumFile)
      .map(ChecksumFile)
    val mainFilesForExistingChecksumFiles = checksumFiles.map(_.mainFilePath)

    // Check all main files exist for all checksum files.
    assert(mainFilesForExistingChecksumFiles.toSet.subsetOf(files.toSet),
      s"Some checksum files don't have main files - checksum files: $checksumFiles / " +
        s"expected main files: $mainFilesForExistingChecksumFiles / actual files: $files")
  }

  override def createManager(path: Path): CheckpointFileManager = {
    createChecksumManager(
      path,
      skipCreationIfFileMissingChecksum =
        SQLConf.STREAMING_CHECKPOINT_FILE_CHECKSUM_SKIP_CREATION_IF_FILE_MISSING_CHECKSUM
        .defaultValue.get)
  }

  /** Create a normal CheckpointFileManager (not the checksum checkpoint manager) */
  protected def createNoChecksumManager(path: Path): CheckpointFileManager

  protected def createChecksumManager(
    path: Path,
    skipCreationIfFileMissingChecksum: Boolean): CheckpointFileManager = {
    new ChecksumCheckpointFileManager(
      createNoChecksumManager(path),
      allowConcurrentDelete = true,
      numThreads = 4,
      skipCreationIfFileMissingChecksum = skipCreationIfFileMissingChecksum)
  }

  private def makeDir(fm: CheckpointFileManager, dir: Path): Unit = {
    assert(!fm.exists(dir))
    fm.mkdirs(dir)
    assert(fm.exists(dir))
  }

  private val content = 123456789
  private val fileSize = 4

  test("detect corrupt file") {
    withTempHadoopPath { basePath =>
      val checksumFm = createManager(basePath)
      // Mkdirs
      val dir = new Path(s"$basePath/dir/subdir/subsubdir")
      makeDir(checksumFm, dir)

      // Create file with checksum
      val path = new Path(s"$dir/file")
      checksumFm.createAtomic(path, overwriteIfPossible = false).writeContent(content).close()
      assert(checksumFm.exists(path))

      // First verify the content of the checksum file
      val regularFm = createNoChecksumManager(basePath)
      val checksumStream = regularFm.open(getChecksumPath(path))
      val checksum = Checksum.fromJson(
        Source.fromInputStream(checksumStream, StandardCharsets.UTF_8.name()).mkString)
      assert(checksum.mainFileSize == fileSize)
      checksumStream.close()

      // now corrupt the file
      // overwrite the file with a different content. This wouldn't update the checksum file.
      regularFm.createAtomic(path, overwriteIfPossible = true).writeContent(content % 10).close()

      val checksumError = intercept[SparkException] {
        // Now try to read the file with the checksum manager.
        checksumFm.open(path).close()
      }

      checkError(
        exception = checksumError,
        condition = "CHECKPOINT_FILE_CHECKSUM_VERIFICATION_FAILED",
        parameters = Map(
          "fileName" -> path.toString,
          "expectedSize" -> fileSize.toString,
          "expectedChecksum" -> "^-?\\d+$", // integer
          "computedSize" -> fileSize.toString,
          "computedChecksum" -> "^-?\\d+$"), // integer
        matchPVals = true)

      checksumFm.close()
    }
  }

  test("non sequential read is not allowed") {
    withTempHadoopPath { basePath =>
      val checksumFm = createManager(basePath)
      // Mkdirs
      val dir = new Path(s"$basePath/dir/subdir/subsubdir")
      makeDir(checksumFm, dir)

      // Create file
      val path = new Path(s"$dir/file")
      checksumFm.createAtomic(path, overwriteIfPossible = false).writeContent(content).close()
      assert(checksumFm.exists(path))

      // Attempt non sequential read
      val inputStream = checksumFm.open(path)

      val unsupported: Seq[FSDataInputStream => Unit] = Seq(
        _.seek(1),
        _.getPos(),
        _.seekToNewSource(1),
        _.read(1, new Array[Byte](1), 0, 1),
        _.readFully(1, new Array[Byte](1), 0, 1),
        _.readFully(1, new Array[Byte](1))
      )

      unsupported.foreach(op => {
        intercept[UnsupportedOperationException] {
          op(inputStream)
        }
      })

      checksumFm.close()
    }
  }

  test("checksum manager can read a file written by other manager") {
    withTempHadoopPath { basePath =>
      val regularFm = createNoChecksumManager(basePath)
      // Mkdirs
      val dir = new Path(s"$basePath/dir/subdir/subsubdir")
      makeDir(regularFm, dir)

      // Create a file using another manager
      val path = new Path(s"$dir/file")
      regularFm.createAtomic(path, overwriteIfPossible = false).writeContent(content).close()
      assert(regularFm.exists(path))

      // Now try to read the file with the checksum manager.
      val checksumFm = createManager(basePath)
      assert(checksumFm.open(path).readContent() == content)
      checksumFm.close()
    }
  }

  test("other manager can read a file written by checksum manager") {
    withTempHadoopPath { basePath =>
      val checksumFm = createManager(basePath)
      // Mkdirs
      val dir = new Path(s"$basePath/dir/subdir/subsubdir")
      makeDir(checksumFm, dir)

      // Create a file using checksum manager
      val path = new Path(s"$dir/file")
      checksumFm.createAtomic(path, overwriteIfPossible = false).writeContent(content).close()
      assert(checksumFm.exists(path))
      checksumFm.close()

      // Now try to read the file with other manager.
      val regularFm = createNoChecksumManager(basePath)
      assert(regularFm.open(path).readContent() == content)
    }
  }

  test("skip checksum creation if file missing checksum") {
    withTempHadoopPath { basePath =>
      val regularFm = createNoChecksumManager(basePath)
      // Mkdirs
      val dir = new Path(s"$basePath/dir/subdir/subsubdir")
      makeDir(regularFm, dir)

      // Create a file using the regular file manager
      val path = new Path(s"$dir/file")
      regularFm.createAtomic(path, overwriteIfPossible = true).writeContent(content).close()
      assert(regularFm.exists(path))

      // Now try to write and read the file with the checksum manager with fallback.
      val checksumFmWithFallback =
        createChecksumManager(basePath, skipCreationIfFileMissingChecksum = true)
      // Overwrite the file with a different content.
      checksumFmWithFallback.createAtomic(
        path, overwriteIfPossible = true).writeContent(content + 1).close()
      assert(checksumFmWithFallback.open(path).readContent() == content + 1)
      // Checksum should not be created since we fallback to the underlying file manager.
      assert(!checksumFmWithFallback.exists(getChecksumPath(path)))

      // Now try to write and read the file with the checksum manager without fallback.
      val checksumFmWithoutFallback =
        createChecksumManager(basePath, skipCreationIfFileMissingChecksum = false)
      // Overwrite the file with a different content.
      checksumFmWithoutFallback.createAtomic(
        path, overwriteIfPossible = true).writeContent(content + 2).close()
      assert(checksumFmWithoutFallback.open(path).readContent() == content + 2)
      // Checksum should be created since we don't fallback to the underlying file manager.
      assert(checksumFmWithoutFallback.exists(getChecksumPath(path)))

      // Try to write and read the file with the checksum manager with fallback when the checksum
      // file already exists.
      checksumFmWithFallback.createAtomic(
        path, overwriteIfPossible = true).writeContent(content + 3).close()
      // This read should succeed since we do not fallback to the underlying file manager, since
      // the checksum file already exists.
      assert(checksumFmWithFallback.open(path).readContent() == content + 3)
      assert(checksumFmWithFallback.exists(getChecksumPath(path)))

      regularFm.close()
      checksumFmWithFallback.close()
      checksumFmWithoutFallback.close()
    }
  }

  test("numThreads = 0 disables thread pool (sequential mode)") {
    withTempHadoopPath { basePath =>
      val fm = new ChecksumCheckpointFileManager(
        createNoChecksumManager(basePath),
        allowConcurrentDelete = true,
        numThreads = 0,
        skipCreationIfFileMissingChecksum = false)
      val path = new Path(basePath, "testfile")
      val checksumPath = getChecksumPath(path)
      // Write a file (main + checksum) in sequential mode
      fm.createAtomic(path, overwriteIfPossible = false).writeContent(42).close()
      // Verify both the main file and checksum file were written to disk
      assert(fm.exists(path), "Main file should exist after write")
      assert(fm.exists(checksumPath), "Checksum file should exist after write")
      // Read it back - readContent() closes the stream, which triggers checksum verification
      assert(fm.open(path).readContent() == 42)
      fm.close()
    }
  }

  test("negative numThreads is invalid") {
    withTempHadoopPath { basePath =>
      val ex = intercept[AssertionError] {
        new ChecksumCheckpointFileManager(
          createNoChecksumManager(basePath),
          allowConcurrentDelete = true,
          numThreads = -1,
          skipCreationIfFileMissingChecksum = false)
      }
      assert(ex.getMessage.contains("numThreads must be a non-negative integer"))
    }
  }

  // Writes a file through a manager over a tracking manager, and runs `f` with the tracking
  // manager and the checksum manager.
  private def withTrackedFile(numThreads: Int)(
      f: (OpenTrackingCheckpointFileManager, ChecksumCheckpointFileManager, Path) => Unit): Unit = {
    withTempHadoopPath { basePath =>
      val tracking = new OpenTrackingCheckpointFileManager(createNoChecksumManager(basePath))
      val fm = new ChecksumCheckpointFileManager(
        tracking,
        allowConcurrentDelete = true,
        numThreads = numThreads,
        skipCreationIfFileMissingChecksum = false)
      val path = new Path(basePath, "testfile")
      fm.createAtomic(path, overwriteIfPossible = false).writeContent(content).close()
      try f(tracking, fm, path) finally fm.close()
    }
  }

  // The streams are opened concurrently, and some of them after the caller got its error.
  private def assertAllClosed(
      tracking: OpenTrackingCheckpointFileManager, expectedOpened: Int): Unit = {
    eventually(timeout(10.seconds)) {
      assert(tracking.openedStreams.size == expectedOpened && tracking.allClosed,
        s"opened streams: ${tracking.openedStreams.size}, all closed: ${tracking.allClosed}")
    }
  }

  Seq(0, 4).foreach { numThreads =>
    test(s"a file that fails to open does not leak the stream of its checksum file " +
      s"(numThreads = $numThreads)") {
      withTrackedFile(numThreads) { (tracking, fm, path) =>
        tracking.failOpenOfMainFile = true
        intercept[IOException] {
          fm.open(path)
        }
        // Only the stream of the checksum file is opened, and nobody holds it after the failure.
        assertAllClosed(tracking, expectedOpened = 1)
      }
    }

    test(s"a checksum file that fails to open does not leak the stream of its main file " +
      s"(numThreads = $numThreads)") {
      withTrackedFile(numThreads) { (tracking, fm, path) =>
        // Not a FileNotFoundException, which open treats as a file without a checksum.
        tracking.failOpenOfChecksumFile = true
        val e = intercept[IOException] {
          fm.open(path)
        }
        assert(e.getMessage.contains("failed to open the checksum file"))
        // Only the stream of the main file is opened, and nobody holds it after the failure.
        assertAllClosed(tracking, expectedOpened = 1)
      }
    }
  }

  test("an open that is interrupted while it waits does not leak the streams of both files") {
    withTrackedFile(numThreads = 4) { (tracking, fm, path) =>
      // The main file opens only after the caller of `open` stopped waiting.
      tracking.holdOpenOfMainFile = new CountDownLatch(1)
      @volatile var error: Throwable = null
      val caller = new Thread(() => {
        try fm.open(path) catch { case t: Throwable => error = t }
      })
      caller.start()
      assert(tracking.mainOpenEntered.await(10, TimeUnit.SECONDS))
      caller.interrupt()
      caller.join(10000)
      assert(error.isInstanceOf[InterruptedException], s"error: $error")

      tracking.holdOpenOfMainFile.countDown()
      assertAllClosed(tracking, expectedOpened = 2)
    }
  }

  private def writeChangelog(fm: CheckpointFileManager, file: Path, version: Int): Unit = {
    val out = codec.compressedOutputStream(fm.createAtomic(file, overwriteIfPossible = false))
    val dataOut = new DataOutputStream(out)
    try {
      dataOut.writeUTF(s"v$version")
      // A version 3 changelog has the lineage in its second line, which this file leaves out.
      if (version == 2) dataOut.writeByte(RecordType.getRecordTypeAsByte(RecordType.EOF_RECORD))
      else dataOut.writeInt(-1)
    } finally {
      dataOut.close()
    }
  }

  private val codec = CompressionCodec.createCodec(new SparkConf(), "lz4")

  test("a changelog reader is constructed after the stream that reads its version is closed") {
    withTrackedFile(numThreads = 4) { (tracking, fm, path) =>
      val file = new Path(path.getParent, "1.changelog")
      writeChangelog(fm, file, version = 2)
      // The close of the stream that reads the version fails, as when the thread is interrupted.
      tracking.failCloseOfFirstStream = true
      intercept[IOException] {
        new StateStoreChangelogReaderFactory(fm, file, codec).constructChangelogReader()
      }
      // The reader must not be created, as nobody would hold it and close its streams.
      assertAllClosed(tracking, expectedOpened = 2)
    }
  }

  test("a changelog reader that fails to read its header does not leak its streams") {
    withTrackedFile(numThreads = 4) { (tracking, fm, path) =>
      val file = new Path(path.getParent, "1.changelog")
      writeChangelog(fm, file, version = 3)
      // The version is v3, and the file has no lineage, so the constructor of the reader fails.
      intercept[EOFException] {
        new StateStoreChangelogReaderFactory(fm, file, codec).constructChangelogReader()
      }
      // The stream of the version and the streams of the reader, of the main and checksum files.
      assertAllClosed(tracking, expectedOpened = 4)
    }
  }
}

class FileContextChecksumCheckpointFileManagerSuite extends ChecksumCheckpointFileManagerSuite {
  protected def createNoChecksumManager(path: Path): CheckpointFileManager = {
    new FileContextBasedCheckpointFileManager(path, new Configuration())
  }
}

class FileSystemChecksumCheckpointFileManagerSuite extends ChecksumCheckpointFileManagerSuite {
  protected def createNoChecksumManager(path: Path): CheckpointFileManager = {
    new FileSystemBasedCheckpointFileManager(path, new Configuration())
  }

  for (numThreads <- Seq(0, 2); failChecksum <- Seq(false, true)) {
    test(s"SPARK-62369: cancel partial creation with $numThreads threads, crc=$failChecksum") {
      withTempHadoopPath { basePath =>
        val path = new Path(basePath, "checkpoint")
        val failedPath = if (failChecksum) {
          ChecksumCheckpointFileManager.getChecksumPath(path)
        } else {
          path
        }
        val conf = new Configuration()
        val failure = new IOException("create failed")
        val underlying = new FileSystemBasedCheckpointFileManager(basePath, conf) {
          override def createAtomic(
              path: Path,
              overwriteIfPossible: Boolean): CancellableFSDataOutputStream = {
            if (path == failedPath) {
              throw failure
            }
            super.createAtomic(path, overwriteIfPossible)
          }
        }
        val fm = new ChecksumCheckpointFileManager(
          underlying, numThreads = numThreads, skipCreationIfFileMissingChecksum = false)
        try {
          assert(intercept[IOException] {
            fm.createAtomic(path, overwriteIfPossible = false)
          } eq failure)
        } finally {
          fm.close()
        }
        assert(path.getFileSystem(conf).listStatus(basePath).isEmpty)
      }
    }
  }

  test("SPARK-62369: cancel pending streams when the caller is interrupted") {
    withTempHadoopPath { basePath =>
      val started = new CountDownLatch(2)
      val allowCreation = new CountDownLatch(1)
      val conf = new Configuration()
      val underlying = new FileSystemBasedCheckpointFileManager(basePath, conf) {
        override def createAtomic(
            path: Path,
            overwriteIfPossible: Boolean): CancellableFSDataOutputStream = {
          started.countDown()
          assert(allowCreation.await(10, TimeUnit.SECONDS))
          super.createAtomic(path, overwriteIfPossible)
        }
      }
      val fm = new ChecksumCheckpointFileManager(
        underlying, numThreads = 2, skipCreationIfFileMissingChecksum = false)
      val interruption = new AtomicReference[InterruptedException]()
      val path = new Path(basePath, "checkpoint")
      val caller = new Thread(() => {
        try {
          fm.createAtomic(path, overwriteIfPossible = false).cancel()
        } catch {
          case e: InterruptedException => interruption.set(e)
        }
      })
      try {
        caller.start()
        assert(started.await(10, TimeUnit.SECONDS))
        caller.interrupt()
        caller.join(10000)
        assert(interruption.get() != null)
      } finally {
        allowCreation.countDown()
        fm.close()
        caller.join(10000)
      }
      assert(path.getFileSystem(conf).listStatus(basePath).isEmpty)
    }
  }
}

/**
 * Delegates to another [[CheckpointFileManager]], records the streams that it opens, and can fail
 * or hold the open of a main file, fail the open of a checksum file, and fail the close of the
 * first stream that it opened.
 */
class OpenTrackingCheckpointFileManager(underlying: CheckpointFileManager)
  extends CheckpointFileManager {

  class TrackedStream(in: FSDataInputStream) extends FSDataInputStream(in) {
    val closed = new AtomicBoolean(false)
    override def close(): Unit = {
      closed.set(true)
      in.close()
      if (failCloseOfFirstStream && (openedStreams.peek() eq this)) {
        throw new IOException("failed to close the stream")
      }
    }
  }

  val openedStreams = new ConcurrentLinkedQueue[TrackedStream]()
  val mainOpenEntered = new CountDownLatch(1)
  @volatile var failOpenOfMainFile = false
  @volatile var failOpenOfChecksumFile = false
  @volatile var failCloseOfFirstStream = false
  @volatile var holdOpenOfMainFile: CountDownLatch = null

  def allClosed: Boolean = openedStreams.stream().allMatch(_.closed.get())

  override def open(path: Path): FSDataInputStream = {
    val isMainFile = !ChecksumCheckpointFileManager.isChecksumFile(path)
    if (isMainFile) {
      mainOpenEntered.countDown()
      if (failOpenOfMainFile) throw new IOException("failed to open the main file")
      Option(holdOpenOfMainFile).foreach(_.await())
    } else if (failOpenOfChecksumFile) {
      throw new IOException("failed to open the checksum file")
    }
    val stream = new TrackedStream(underlying.open(path))
    openedStreams.add(stream)
    stream
  }

  override def createAtomic(path: Path, overwriteIfPossible: Boolean)
    : CheckpointFileManager.CancellableFSDataOutputStream =
    underlying.createAtomic(path, overwriteIfPossible)
  override def list(path: Path, filter: PathFilter): Array[FileStatus] =
    underlying.list(path, filter)
  override def mkdirs(path: Path): Unit = underlying.mkdirs(path)
  override def exists(path: Path): Boolean = underlying.exists(path)
  override def delete(path: Path): Unit = underlying.delete(path)
  override def isLocal: Boolean = underlying.isLocal
  override def createCheckpointDirectory(): Path = underlying.createCheckpointDirectory()
  override def close(): Unit = underlying.close()
}
