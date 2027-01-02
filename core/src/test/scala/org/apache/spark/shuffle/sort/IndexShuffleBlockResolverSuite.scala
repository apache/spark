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

package org.apache.spark.shuffle.sort

import java.io.{BufferedOutputStream, DataInputStream, DataOutputStream, File, FileInputStream, FileOutputStream, IOException}
import java.nio.ByteBuffer
import java.util.Collections
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import org.mockito.{Mock, MockitoAnnotations}
import org.mockito.Answers.RETURNS_SMART_NULLS
import org.mockito.ArgumentMatchers.{any, anyLong, eq => meq}
import org.mockito.Mockito._
import org.mockito.invocation.InvocationOnMock
import org.roaringbitmap.RoaringBitmap

import org.apache.spark.{SparkConf, SparkEnv, SparkException, SparkFunSuite}
import org.apache.spark.internal.config
import org.apache.spark.shuffle.{IndexShuffleBlockResolver, ShuffleBlockInfo}
import org.apache.spark.shuffle.sort.io.LocalDiskShuffleExecutorComponents
import org.apache.spark.storage._
import org.apache.spark.util.{SslTestUtils, Utils}
import org.apache.spark.util.collection.OpenHashSet

class IndexShuffleBlockResolverSuite extends SparkFunSuite {

  @Mock(answer = RETURNS_SMART_NULLS) private var blockManager: BlockManager = _
  @Mock(answer = RETURNS_SMART_NULLS) private var diskBlockManager: DiskBlockManager = _

  def createSparkConf(): SparkConf = {
    new SparkConf(loadDefaults = false)
  }

  private var tempDir: File = _
  private val conf: SparkConf = createSparkConf()
  private val appId = "TESTAPP"

  override def beforeEach(): Unit = {
    super.beforeEach()
    tempDir = Utils.createTempDir()
    MockitoAnnotations.openMocks(this).close()

    when(blockManager.diskBlockManager).thenReturn(diskBlockManager)
    when(diskBlockManager.getFile(any[BlockId])).thenAnswer(
      (invocation: InvocationOnMock) => new File(tempDir, invocation.getArguments.head.toString))
    when(diskBlockManager.getFile(any[String])).thenAnswer(
      (invocation: InvocationOnMock) => new File(tempDir, invocation.getArguments.head.toString))
    when(diskBlockManager.getMergedShuffleFile(
      any[BlockId], any[Option[Array[String]]])).thenAnswer(
      (invocation: InvocationOnMock) => new File(tempDir, invocation.getArguments.head.toString))
    when(diskBlockManager.localDirs).thenReturn(Array(tempDir))
    when(diskBlockManager.createTempFileWith(any(classOf[File])))
      .thenAnswer { invocationOnMock =>
        val file = invocationOnMock.getArguments()(0).asInstanceOf[File]
        Utils.tempFileWith(file)
      }
    conf.set("spark.app.id", appId)
  }

  override def afterEach(): Unit = {
    try {
      Utils.deleteRecursively(tempDir)
    } finally {
      super.afterEach()
    }
  }

  test("commit shuffle files multiple times") {
    val shuffleId = 1
    val mapId = 2
    val idxName = s"shuffle_${shuffleId}_${mapId}_0.index"
    val resolver = new IndexShuffleBlockResolver(conf, blockManager)
    val lengths = Array[Long](10, 0, 20)
    val dataTmp = File.createTempFile("shuffle", null, tempDir)
    val out = new FileOutputStream(dataTmp)
    Utils.tryWithSafeFinally {
      out.write(new Array[Byte](30))
    } {
      out.close()
    }
    resolver.writeMetadataFileAndCommit(shuffleId, mapId, lengths, Array.empty, dataTmp)

    val indexFile = new File(tempDir.getAbsolutePath, idxName)
    val dataFile = resolver.getDataFile(shuffleId, mapId)

    assert(indexFile.exists())
    assert(indexFile.length() === (lengths.length + 1) * 8)
    assert(dataFile.exists())
    assert(dataFile.length() === 30)
    assert(!dataTmp.exists())

    val lengths2 = new Array[Long](3)
    val dataTmp2 = File.createTempFile("shuffle", null, tempDir)
    val out2 = new FileOutputStream(dataTmp2)
    Utils.tryWithSafeFinally {
      out2.write(Array[Byte](1))
      out2.write(new Array[Byte](29))
    } {
      out2.close()
    }
    resolver.writeMetadataFileAndCommit(shuffleId, mapId, lengths2, Array.empty, dataTmp2)

    assert(indexFile.length() === (lengths.length + 1) * 8)
    assert(lengths2.toSeq === lengths.toSeq)
    assert(dataFile.exists())
    assert(dataFile.length() === 30)
    assert(!dataTmp2.exists())

    // The dataFile should be the previous one
    val firstByte = new Array[Byte](1)
    val dataIn = new FileInputStream(dataFile)
    Utils.tryWithSafeFinally {
      dataIn.read(firstByte)
    } {
      dataIn.close()
    }
    assert(firstByte(0) === 0)

    // The index file should not change
    val indexIn = new DataInputStream(new FileInputStream(indexFile))
    Utils.tryWithSafeFinally {
      indexIn.readLong() // the first offset is always 0
      assert(indexIn.readLong() === 10, "The index file should not change")
    } {
      indexIn.close()
    }

    // remove data file
    dataFile.delete()

    val lengths3 = Array[Long](7, 10, 15, 3)
    val dataTmp3 = File.createTempFile("shuffle", null, tempDir)
    val out3 = new FileOutputStream(dataTmp3)
    Utils.tryWithSafeFinally {
      out3.write(Array[Byte](2))
      out3.write(new Array[Byte](34))
    } {
      out3.close()
    }
    resolver.writeMetadataFileAndCommit(shuffleId, mapId, lengths3, Array.empty, dataTmp3)
    assert(indexFile.length() === (lengths3.length + 1) * 8)
    assert(lengths3.toSeq != lengths.toSeq)
    assert(dataFile.exists())
    assert(dataFile.length() === 35)
    assert(!dataTmp3.exists())

    // The dataFile should be the new one, since we deleted the dataFile from the first attempt
    val dataIn2 = new FileInputStream(dataFile)
    Utils.tryWithSafeFinally {
      dataIn2.read(firstByte)
    } {
      dataIn2.close()
    }
    assert(firstByte(0) === 2)

    // The index file should be updated, since we deleted the dataFile from the first attempt
    val indexIn2 = new DataInputStream(new FileInputStream(indexFile))
    Utils.tryWithSafeFinally {
      indexIn2.readLong() // the first offset is always 0
      assert(indexIn2.readLong() === 7, "The index file should be updated")
    } {
      indexIn2.close()
    }
  }

  test("SPARK-33198 getMigrationBlocks should not fail at missing files") {
    val resolver = new IndexShuffleBlockResolver(conf, blockManager)
    assert(resolver.getMigrationBlocks(ShuffleBlockInfo(Int.MaxValue, Long.MaxValue)).isEmpty)
  }

  test("getMergedBlockData should return expected FileSegmentManagedBuffer list") {
    val shuffleId = 1
    val shuffleMergeId = 0
    val reduceId = 1
    val dataFileName = s"shuffleMerged_${appId}_${shuffleId}_${shuffleMergeId}_$reduceId.data"
    val dataFile = new File(tempDir.getAbsolutePath, dataFileName)
    val out = new FileOutputStream(dataFile)
    Utils.tryWithSafeFinally {
      out.write(new Array[Byte](30))
    } {
      out.close()
    }
    val indexFileName = s"shuffleMerged_${appId}_${shuffleId}_${shuffleMergeId}_$reduceId.index"
    generateMergedShuffleIndexFile(indexFileName)
    val resolver = new IndexShuffleBlockResolver(conf, blockManager)
    val dirs = Some(Array[String](tempDir.getAbsolutePath))
    val managedBufferList =
      resolver.getMergedBlockData(ShuffleMergedBlockId(shuffleId, shuffleMergeId, reduceId),
        dirs)
    assert(managedBufferList.size === 3)
    assert(managedBufferList(0).size === 10)
    assert(managedBufferList(1).size === 0)
    assert(managedBufferList(2).size === 20)
  }

  test("getMergedBlockMeta should return expected MergedBlockMeta") {
    val shuffleId = 1
    val shuffleMergeId = 0
    val reduceId = 1
    val metaFileName = s"shuffleMerged_${appId}_${shuffleId}_${shuffleMergeId}_$reduceId.meta"
    val metaFile = new File(tempDir.getAbsolutePath, metaFileName)
    val chunkTracker = new RoaringBitmap()
    val metaFileOutputStream = new FileOutputStream(metaFile)
    val outMeta = new DataOutputStream(metaFileOutputStream)
    Utils.tryWithSafeFinally {
      chunkTracker.add(1)
      chunkTracker.add(2)
      chunkTracker.serialize(outMeta)
      chunkTracker.clear()
      chunkTracker.add(3)
      chunkTracker.add(4)
      chunkTracker.serialize(outMeta)
      chunkTracker.clear()
      chunkTracker.add(5)
      chunkTracker.add(6)
      chunkTracker.serialize(outMeta)
    }{
      outMeta.close()
    }
    val indexFileName = s"shuffleMerged_${appId}_${shuffleId}_${shuffleMergeId}_$reduceId.index"
    generateMergedShuffleIndexFile(indexFileName)
    val resolver = new IndexShuffleBlockResolver(conf, blockManager)
    val dirs = Some(Array[String](tempDir.getAbsolutePath))
    val mergedBlockMeta =
      resolver.getMergedBlockMeta(
        ShuffleMergedBlockId(shuffleId, shuffleMergeId, reduceId),
        dirs)
    assert(mergedBlockMeta.getNumChunks === 3)
    assert(mergedBlockMeta.readChunkBitmaps().length === 3)
    assert(mergedBlockMeta.readChunkBitmaps()(0).contains(1))
    assert(mergedBlockMeta.readChunkBitmaps()(0).contains(2))
    assert(!mergedBlockMeta.readChunkBitmaps()(0).contains(3))
    assert(mergedBlockMeta.readChunkBitmaps()(1).contains(3))
    assert(mergedBlockMeta.readChunkBitmaps()(1).contains(4))
    assert(!mergedBlockMeta.readChunkBitmaps()(1).contains(5))
    assert(mergedBlockMeta.readChunkBitmaps()(2).contains(5))
    assert(mergedBlockMeta.readChunkBitmaps()(2).contains(6))
    assert(!mergedBlockMeta.readChunkBitmaps()(2).contains(1))
  }

  private def generateMergedShuffleIndexFile(indexFileName: String): Unit = {
    val lengths = Array[Long](10, 0, 20)
    val indexFile = new File(tempDir.getAbsolutePath, indexFileName)
    val outIndex = new DataOutputStream(new BufferedOutputStream(new FileOutputStream(indexFile)))
    Utils.tryWithSafeFinally {
      var offset = 0L
      outIndex.writeLong(offset)
      for (length <- lengths) {
        offset += length
        outIndex.writeLong(offset)
      }
    } {
      outIndex.close()
    }
  }

  test("write checksum file") {
    val resolver = new IndexShuffleBlockResolver(conf, blockManager)
    val dataTmp = File.createTempFile("shuffle", null, tempDir)
    val indexInMemory = Array[Long](0, 1, 2, 3, 4, 5, 6, 7, 8, 9)
    val checksumsInMemory = Array[Long](0, 1, 2, 3, 4, 5, 6, 7, 8, 9)
    resolver.writeMetadataFileAndCommit(0, 0, indexInMemory, checksumsInMemory, dataTmp)
    val checksumFile = resolver.getChecksumFile(0, 0, conf.get(config.SHUFFLE_CHECKSUM_ALGORITHM))
    assert(checksumFile.exists())
    val checksumFileName = checksumFile.toString
    val checksumAlgo = checksumFileName.substring(checksumFileName.lastIndexOf(".") + 1)
    assert(checksumAlgo === conf.get(config.SHUFFLE_CHECKSUM_ALGORITHM))
    val checksumsFromFile = resolver.getChecksums(checksumFile, 10)
    assert(checksumsInMemory === checksumsFromFile)
  }

  test("SPARK-57504: getChecksums returns null instead of throwing NPE when the " +
    "checksum file cannot be opened") {
    val resolver = new IndexShuffleBlockResolver(conf, blockManager)
    // If opening the checksum file fails, getChecksums is meant to return null: it
    // already catches IOException/EOFException. But the old non-null-safe
    // `finally { in.close() }` threw NPE when the failure came from the stream
    // constructor (`in` was still null), masking the original error. The sibling
    // methods checkIndexAndDataFile and getMergedBlockData already handle this
    // correctly. Force a constructor failure with a file that appears to exist but
    // cannot be opened.
    val unopenableChecksumFile = new File(tempDir, "missing.checksum") {
      override def exists(): Boolean = true
    }
    assert(resolver.getChecksums(unopenableChecksumFile, 10) === null)
  }

  private def isBlockedOnLock(state: Thread.State): Boolean = {
    state == Thread.State.WAITING || state == Thread.State.BLOCKED
  }

  private def waitUntilBlockedOnLock(
      thread: Thread,
      overlapDetected: () => Boolean): Unit = {
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
    while (!isBlockedOnLock(thread.getState) &&
      thread.isAlive &&
      !overlapDetected() &&
      System.nanoTime() < deadline) {
      Thread.sleep(1)
    }
    assert(!overlapDetected(), "Detected concurrent entry into the same map lock")
    assert(isBlockedOnLock(thread.getState),
      s"Expected peer thread to block on lock, but state was ${thread.getState}")
  }

  private def runSerialized(
      t1: Thread,
      err1: AtomicReference[Throwable],
      firstInLock: CountDownLatch,
      t2: Thread,
      err2: AtomicReference[Throwable],
      secondGate: CountDownLatch): Unit = {
    var t2Started = false
    var t1Failed = false
    try {
      t1.start()
      val entered = firstInLock.await(10, TimeUnit.SECONDS)
      if (!entered) {
        secondGate.countDown()
        t1.interrupt()
        fail("First worker thread did not enter lock in time")
      }
      if (err1.get() == null) {
        t2.start()
        t2Started = true
      } else {
        t1Failed = true
      }
    } finally {
      if (t2Started) {
        joinAndCheck(t1, err1, t2, err2)
      } else {
        secondGate.countDown()
        t1.join(5000)
        if (t1.isAlive) {
          t1.interrupt()
          t1.join(5000)
        }
        if (t1Failed) {
          Option(err1.get()).foreach(throw _)
        }
      }
    }
  }

  private def joinAndCheck(
      t1: Thread,
      err1: AtomicReference[Throwable],
      t2: Thread,
      err2: AtomicReference[Throwable]): Unit = {
    try {
      t1.join(15000)
      t2.join(15000)
      val e1 = err1.get()
      val e2 = err2.get()
      if (e1 != null && e2 != null) {
        e1.addSuppressed(e2)
        throw e1
      }
      if (e1 != null) throw e1
      if (e2 != null) throw e2
      assert(!t1.isAlive, "First worker thread did not finish in time")
      assert(!t2.isAlive, "Second worker thread did not finish in time")
    } finally {
      if (t1.isAlive) {
        t1.interrupt()
        t1.join(5000)
      }
      if (t2.isAlive) {
        t2.interrupt()
        t2.join(5000)
      }
    }
  }

  test("concurrent writeMetadataFileAndCommit for same (shuffleId, mapId) is serialized") {
    val shuffleId = 1
    val mapId = 2L
    val inCritical = new AtomicInteger(0)
    val maxConcurrent = new AtomicInteger(0)
    val indexLengthCalls = new AtomicInteger(0)
    val dataFileLookups = new AtomicInteger(0)
    val firstInLock = new CountDownLatch(1)
    val secondBeforeLock = new CountDownLatch(1)
    val t2Ref = new AtomicReference[Thread]()

    doAnswer { (invocation: InvocationOnMock) =>
      invocation.getArguments.head match {
        case id @ ShuffleIndexBlockId(`shuffleId`, `mapId`, _) =>
          new File(tempDir, id.toString) {
            override def length(): Long = {
              val current = inCritical.incrementAndGet()
              maxConcurrent.accumulateAndGet(current, Math.max)
              try {
                if (indexLengthCalls.incrementAndGet() == 1) {
                  firstInLock.countDown()
                  assert(secondBeforeLock.await(10, TimeUnit.SECONDS))
                  waitUntilBlockedOnLock(t2Ref.get(), () => maxConcurrent.get() > 1)
                }
                super.length()
              } finally {
                inCritical.decrementAndGet()
              }
            }
          }
        case id @ ShuffleDataBlockId(`shuffleId`, `mapId`, _) =>
          if (dataFileLookups.incrementAndGet() == 2) {
            secondBeforeLock.countDown()
          }
          new File(tempDir, id.toString)
        case id =>
          new File(tempDir, id.toString)
      }
    }.when(diskBlockManager).getFile(any[BlockId])

    val testConf = conf.clone().set(config.SHUFFLE_CHECKSUM_ENABLED, true)
    val resolver = new IndexShuffleBlockResolver(testConf, blockManager)
    val lengths1 = Array[Long](10, 0, 20)
    val checksums1 = Array[Long](101L, 102L, 103L)
    val dataTmp1 = File.createTempFile("shuffle1", null, tempDir)
    Utils.tryWithResource(new FileOutputStream(dataTmp1)) { out =>
      out.write(Array[Byte](1))
      out.write(new Array[Byte](29))
    }

    val lengths2 = Array[Long](5, 15, 10)
    val checksums2 = Array[Long](201L, 202L, 203L)
    val dataTmp2 = File.createTempFile("shuffle2", null, tempDir)
    Utils.tryWithResource(new FileOutputStream(dataTmp2)) { out =>
      out.write(Array[Byte](2))
      out.write(new Array[Byte](29))
    }

    val err1 = new AtomicReference[Throwable]()
    val err2 = new AtomicReference[Throwable]()
    val t1 = new Thread("commit-same-map-1") {
      override def run(): Unit = {
        try {
          resolver.writeMetadataFileAndCommit(shuffleId, mapId, lengths1, checksums1, dataTmp1)
        } catch {
          case t: Throwable => err1.set(t)
        } finally {
          firstInLock.countDown()
        }
      }
    }
    val t2 = new Thread("commit-same-map-2") {
      override def run(): Unit = {
        try {
          resolver.writeMetadataFileAndCommit(shuffleId, mapId, lengths2, checksums2, dataTmp2)
        } catch {
          case t: Throwable => err2.set(t)
        } finally {
          secondBeforeLock.countDown()
        }
      }
    }
    t2Ref.set(t2)

    runSerialized(t1, err1, firstInLock, t2, err2, secondBeforeLock)

    assert(maxConcurrent.get() === 1)
    assert(lengths2.toSeq === lengths1.toSeq)
    assert(checksums2.toSeq === checksums1.toSeq)
    assert(!dataTmp1.exists())
    assert(!dataTmp2.exists())

    val dataFile = new File(tempDir, ShuffleDataBlockId(shuffleId, mapId, 0).toString)
    val firstByte = new Array[Byte](1)
    Utils.tryWithResource(new FileInputStream(dataFile)) { in =>
      assert(in.read(firstByte) === 1)
    }
    assert(firstByte(0) === 1)

    val checksumFile =
      resolver.getChecksumFile(shuffleId, mapId, testConf.get(config.SHUFFLE_CHECKSUM_ALGORITHM))
    assert(resolver.getChecksums(checksumFile, 3).toSeq === checksums1.toSeq)
  }

  test("concurrent writeMetadataFileAndCommit for different (shuffleId, mapId) runs in parallel") {
    def verifyParallelCommit(pair1: (Int, Long), pair2: (Int, Long)): Unit = {
      val bothInLock = new CountDownLatch(2)
      doAnswer { (invocation: InvocationOnMock) =>
        invocation.getArguments.head match {
          case id: ShuffleIndexBlockId =>
            val entered = new AtomicBoolean(false)
            new File(tempDir, id.toString) {
              override def length(): Long = {
                if (entered.compareAndSet(false, true)) {
                  bothInLock.countDown()
                  assert(bothInLock.await(10, TimeUnit.SECONDS),
                    s"Expected commits for $pair1 and $pair2 to execute in parallel")
                }
                super.length()
              }
            }
          case id =>
            new File(tempDir, id.toString)
        }
      }.when(diskBlockManager).getFile(any[BlockId])

      val resolver = new IndexShuffleBlockResolver(conf, blockManager)
      val err1 = new AtomicReference[Throwable]()
      val err2 = new AtomicReference[Throwable]()
      def makeThread(pair: (Int, Long), err: AtomicReference[Throwable]): Thread = {
        val (sId, mId) = pair
        val dataTmp = File.createTempFile(s"shuffle_${sId}_$mId", null, tempDir)
        Utils.tryWithResource(new FileOutputStream(dataTmp)) { out =>
          out.write(new Array[Byte](20))
        }
        new Thread(s"commit-parallel-${sId}_$mId") {
          override def run(): Unit = {
            try {
              resolver.writeMetadataFileAndCommit(
                sId, mId, Array[Long](5, 15), Array.empty, dataTmp)
            } catch {
              case t: Throwable =>
                err.set(t)
                bothInLock.countDown()
            }
          }
        }
      }
      val t1 = makeThread(pair1, err1)
      val t2 = makeThread(pair2, err2)
      t1.start()
      t2.start()
      joinAndCheck(t1, err1, t2, err2)

      Seq(pair1, pair2).foreach { case (sId, mId) =>
        val indexFile = new File(tempDir, ShuffleIndexBlockId(sId, mId, 0).toString)
        val dataFile = new File(tempDir, ShuffleDataBlockId(sId, mId, 0).toString)
        assert(indexFile.exists() && indexFile.length() === 24L)
        assert(dataFile.exists() && dataFile.length() === 20L)
      }
    }

    // Same shuffleId, different mapId
    verifyParallelCommit((1, 0L), (1, 1L))
    // Different shuffleId, same mapId
    verifyParallelCommit((2, 0L), (3, 0L))
  }

  test("concurrent putShuffleBlockAsStream onComplete for same map is serialized") {
    Seq(ShuffleDataBlockId(1, 2L, 0), ShuffleIndexBlockId(1, 2L, 0)).foreach { blockId =>
      val shuffleId = blockId match {
        case ShuffleDataBlockId(s, _, _) => s
        case ShuffleIndexBlockId(s, _, _) => s
        case other => fail(s"Unexpected blockId: $other")
      }
      val mapId = blockId match {
        case ShuffleDataBlockId(_, m, _) => m
        case ShuffleIndexBlockId(_, m, _) => m
        case other => fail(s"Unexpected blockId: $other")
      }
      val inCritical = new AtomicInteger(0)
      val maxConcurrent = new AtomicInteger(0)
      val lengthCalls = new AtomicInteger(0)
      val renameCalls = new AtomicInteger(0)
      val firstInLock = new CountDownLatch(1)
      val secondBeforeLock = new CountDownLatch(1)
      val t2Ref = new AtomicReference[Thread]()

      doAnswer { (invocationOnMock: InvocationOnMock) =>
        val file = invocationOnMock.getArguments()(0).asInstanceOf[File]
        val tmp = Utils.tempFileWith(file)
        new File(tmp.getPath) {
          override def length(): Long = {
            if (lengthCalls.incrementAndGet() == 2) {
              secondBeforeLock.countDown()
            }
            super.length()
          }

          override def renameTo(dest: File): Boolean = {
            val current = inCritical.incrementAndGet()
            maxConcurrent.accumulateAndGet(current, Math.max)
            try {
              if (renameCalls.incrementAndGet() == 1) {
                firstInLock.countDown()
                assert(secondBeforeLock.await(10, TimeUnit.SECONDS))
                waitUntilBlockedOnLock(t2Ref.get(), () => maxConcurrent.get() > 1)
              }
              super.renameTo(dest)
            } finally {
              inCritical.decrementAndGet()
            }
          }
        }
      }.when(diskBlockManager).createTempFileWith(any(classOf[File]))

      val resolver = new IndexShuffleBlockResolver(conf, blockManager)
      val cb1 = resolver.putShuffleBlockAsStream(blockId, null)
      val cb2 = resolver.putShuffleBlockAsStream(blockId, null)
      val cb1Done = new AtomicBoolean(false)
      val cb2Done = new AtomicBoolean(false)
      val err1 = new AtomicReference[Throwable]()
      val err2 = new AtomicReference[Throwable]()

      try {
        cb1.onData("stream1", ByteBuffer.wrap(Array.fill[Byte](16)(1)))
        cb2.onData("stream2", ByteBuffer.wrap(Array.fill[Byte](24)(2)))

        val t1 = new Thread(s"migrate-same-${blockId.name}-1") {
          override def run(): Unit = {
            try {
              cb1.onComplete("stream1")
              cb1Done.set(true)
            } catch {
              case t: Throwable => err1.set(t)
            } finally {
              firstInLock.countDown()
            }
          }
        }
        val t2 = new Thread(s"migrate-same-${blockId.name}-2") {
          override def run(): Unit = {
            try {
              cb2.onComplete("stream2")
              cb2Done.set(true)
            } catch {
              case t: Throwable => err2.set(t)
            } finally {
              secondBeforeLock.countDown()
            }
          }
        }
        t2Ref.set(t2)

        runSerialized(t1, err1, firstInLock, t2, err2, secondBeforeLock)
      } finally {
        if (!cb1Done.get()) cb1.onFailure("stream1", new RuntimeException("cleanup"))
        if (!cb2Done.get()) cb2.onFailure("stream2", new RuntimeException("cleanup"))
      }

      assert(maxConcurrent.get() === 1)
      assert(renameCalls.get() === 2)
      val targetFile = new File(tempDir, blockId.toString)
      assert(targetFile.exists() && targetFile.length() === 24L)
      assert(resolver.taskIdMapsForShuffle.get(shuffleId).contains(mapId))
      verify(blockManager, times(2)).reportBlockStatus(
        meq(blockId), any[BlockStatus], anyLong(), any[Option[Long]])
    }
  }

  test("concurrent putShuffleBlockAsStream onComplete for different maps runs in parallel") {
    val bothInLock = new CountDownLatch(2)
    doAnswer { (invocationOnMock: InvocationOnMock) =>
      val file = invocationOnMock.getArguments()(0).asInstanceOf[File]
      val tmp = Utils.tempFileWith(file)
      val entered = new AtomicBoolean(false)
      new File(tmp.getPath) {
        override def renameTo(dest: File): Boolean = {
          if (entered.compareAndSet(false, true)) {
            bothInLock.countDown()
            assert(bothInLock.await(10, TimeUnit.SECONDS),
              "Expected concurrent migrations for distinct maps to execute in parallel")
          }
          super.renameTo(dest)
        }
      }
    }.when(diskBlockManager).createTempFileWith(any(classOf[File]))

    val resolver = new IndexShuffleBlockResolver(conf, blockManager)
    val block1 = ShuffleIndexBlockId(1, 0L, 0)
    val block2 = ShuffleIndexBlockId(1, 1L, 0)
    val cb1 = resolver.putShuffleBlockAsStream(block1, null)
    val cb2 = resolver.putShuffleBlockAsStream(block2, null)
    val cb1Done = new AtomicBoolean(false)
    val cb2Done = new AtomicBoolean(false)
    val err1 = new AtomicReference[Throwable]()
    val err2 = new AtomicReference[Throwable]()

    try {
      cb1.onData("stream1", ByteBuffer.wrap(Array.fill[Byte](16)(1)))
      cb2.onData("stream2", ByteBuffer.wrap(Array.fill[Byte](16)(2)))
      val t1 = new Thread("migrate-parallel-1") {
        override def run(): Unit = {
          try {
            cb1.onComplete("stream1")
            cb1Done.set(true)
          } catch {
            case t: Throwable =>
              err1.set(t)
              bothInLock.countDown()
          }
        }
      }
      val t2 = new Thread("migrate-parallel-2") {
        override def run(): Unit = {
          try {
            cb2.onComplete("stream2")
            cb2Done.set(true)
          } catch {
            case t: Throwable =>
              err2.set(t)
              bothInLock.countDown()
          }
        }
      }
      t1.start()
      t2.start()
      joinAndCheck(t1, err1, t2, err2)
    } finally {
      if (!cb1Done.get()) cb1.onFailure("stream1", new RuntimeException("cleanup"))
      if (!cb2Done.get()) cb2.onFailure("stream2", new RuntimeException("cleanup"))
    }

    assert(new File(tempDir, block1.toString).length() === 16L)
    assert(new File(tempDir, block2.toString).length() === 16L)
  }

  test("removeDataByMap is serialized with writeMetadataFileAndCommit for same map") {
    val shuffleId = 1
    val mapId = 2L
    val inCommitCritical = new AtomicBoolean(false)
    val sawOverlap = new AtomicBoolean(false)
    val commitInLock = new CountDownLatch(1)
    val removeStarted = new CountDownLatch(1)
    val indexEntered = new AtomicBoolean(false)
    val t2Ref = new AtomicReference[Thread]()

    doAnswer { (invocation: InvocationOnMock) =>
      invocation.getArguments.head match {
        case id @ ShuffleIndexBlockId(`shuffleId`, `mapId`, _) =>
          new File(tempDir, id.toString) {
            override def length(): Long = {
              if (indexEntered.compareAndSet(false, true)) {
                inCommitCritical.set(true)
                try {
                  commitInLock.countDown()
                  assert(removeStarted.await(10, TimeUnit.SECONDS))
                  waitUntilBlockedOnLock(t2Ref.get(), () => sawOverlap.get())
                  super.length()
                } finally {
                  inCommitCritical.set(false)
                }
              } else {
                super.length()
              }
            }
          }
        case id @ ShuffleDataBlockId(`shuffleId`, `mapId`, _) =>
          new File(tempDir, id.toString) {
            override def exists(): Boolean = {
              if (inCommitCritical.get()) {
                sawOverlap.set(true)
              }
              super.exists()
            }
          }
        case id =>
          new File(tempDir, id.toString)
      }
    }.when(diskBlockManager).getFile(any[BlockId])

    val testConf = conf.clone().set(config.SHUFFLE_CHECKSUM_ENABLED, true)
    val resolver = new IndexShuffleBlockResolver(testConf, blockManager)
    val dataTmp = File.createTempFile("shuffle", null, tempDir)
    Utils.tryWithResource(new FileOutputStream(dataTmp)) { out =>
      out.write(new Array[Byte](30))
    }

    val err1 = new AtomicReference[Throwable]()
    val err2 = new AtomicReference[Throwable]()
    val t1 = new Thread("commit-vs-remove-1") {
      override def run(): Unit = {
        try {
          resolver.writeMetadataFileAndCommit(
            shuffleId, mapId, Array[Long](10, 20), Array[Long](11L, 22L), dataTmp)
        } catch {
          case t: Throwable => err1.set(t)
        } finally {
          commitInLock.countDown()
        }
      }
    }
    val t2 = new Thread("commit-vs-remove-2") {
      override def run(): Unit = {
        try {
          removeStarted.countDown()
          resolver.removeDataByMap(shuffleId, mapId)
        } catch {
          case t: Throwable => err2.set(t)
        }
      }
    }
    t2Ref.set(t2)

    runSerialized(t1, err1, commitInLock, t2, err2, removeStarted)

    assert(!sawOverlap.get())
    assert(!new File(tempDir, ShuffleDataBlockId(shuffleId, mapId, 0).toString).exists())
    assert(!new File(tempDir, ShuffleIndexBlockId(shuffleId, mapId, 0).toString).exists())
    val checksumFile =
      resolver.getChecksumFile(shuffleId, mapId, testConf.get(config.SHUFFLE_CHECKSUM_ALGORITHM))
    assert(!checksumFile.exists())
  }

  test("removeDataByMap with checksum disabled deletes data and index without checksum lookup") {
    val testConf = conf.clone().set(config.SHUFFLE_CHECKSUM_ENABLED, false)
    val resolver = new IndexShuffleBlockResolver(testConf, blockManager)
    val shuffleId = 1
    val mapId = 3L
    val dataTmp = File.createTempFile("shuffle", null, tempDir)
    Utils.tryWithResource(new FileOutputStream(dataTmp)) { out =>
      out.write(new Array[Byte](20))
    }
    resolver.writeMetadataFileAndCommit(shuffleId, mapId, Array[Long](10, 10), Array.empty, dataTmp)

    val dataFile = new File(tempDir, ShuffleDataBlockId(shuffleId, mapId, 0).toString)
    val indexFile = new File(tempDir, ShuffleIndexBlockId(shuffleId, mapId, 0).toString)
    assert(dataFile.exists() && indexFile.exists())

    resolver.removeDataByMap(shuffleId, mapId)
    assert(!dataFile.exists())
    assert(!indexFile.exists())
    verify(diskBlockManager, never()).getFile(any[String])
  }

  test("map lock is released when critical section throws an exception") {
    val shuffleId = 1
    val mapId = 4L
    val failFirstRename = new AtomicBoolean(true)
    doAnswer { (invocationOnMock: InvocationOnMock) =>
      val file = invocationOnMock.getArguments()(0).asInstanceOf[File]
      val tmp = Utils.tempFileWith(file)
      new File(tmp.getPath) {
        override def renameTo(dest: File): Boolean = {
          if (failFirstRename.compareAndSet(true, false)) {
            false
          } else {
            super.renameTo(dest)
          }
        }
      }
    }.when(diskBlockManager).createTempFileWith(any(classOf[File]))

    val resolver = new IndexShuffleBlockResolver(conf, blockManager)
    val dataTmp1 = File.createTempFile("shuffle-fail", null, tempDir)
    Utils.tryWithResource(new FileOutputStream(dataTmp1)) { out =>
      out.write(new Array[Byte](10))
    }
    intercept[SparkException] {
      resolver.writeMetadataFileAndCommit(shuffleId, mapId, Array[Long](10), Array.empty, dataTmp1)
    }

    // Verify from a distinct thread that the map lock was released after the exception.
    val commitErr = new AtomicReference[Throwable]()
    val tCommit = new Thread("reacquire-after-commit-error") {
      override def run(): Unit = {
        try {
          val dataTmp2 = File.createTempFile("shuffle-ok", null, tempDir)
          Utils.tryWithResource(new FileOutputStream(dataTmp2)) { out =>
            out.write(new Array[Byte](10))
          }
          resolver.writeMetadataFileAndCommit(
            shuffleId, mapId, Array[Long](10), Array.empty, dataTmp2)
        } catch {
          case t: Throwable => commitErr.set(t)
        }
      }
    }
    tCommit.start()
    tCommit.join(10000)
    assert(!tCommit.isAlive, "Map lock was not released after writeMetadataFileAndCommit failure")
    Option(commitErr.get()).foreach(throw _)

    // Repeat the same lock-release check for putShuffleBlockAsStream.onComplete.
    failFirstRename.set(true)
    val blockId = ShuffleDataBlockId(shuffleId, mapId, 0)
    val failingCb = resolver.putShuffleBlockAsStream(blockId, null)
    failingCb.onData("fail", ByteBuffer.wrap(Array.fill[Byte](8)(1)))
    try {
      intercept[SparkException] {
        failingCb.onComplete("fail")
      }
    } finally {
      failingCb.onFailure("fail", new RuntimeException("cleanup"))
    }

    val migrateErr = new AtomicReference[Throwable]()
    val tMigrate = new Thread("reacquire-after-migrate-error") {
      override def run(): Unit = {
        val okCb = resolver.putShuffleBlockAsStream(blockId, null)
        var done = false
        try {
          okCb.onData("ok", ByteBuffer.wrap(Array.fill[Byte](12)(2)))
          okCb.onComplete("ok")
          done = true
        } catch {
          case t: Throwable => migrateErr.set(t)
        } finally {
          if (!done) okCb.onFailure("ok", new RuntimeException("cleanup"))
        }
      }
    }
    tMigrate.start()
    tMigrate.join(10000)
    assert(!tMigrate.isAlive, "Map lock was not released after putShuffleBlockAsStream failure")
    Option(migrateErr.get()).foreach(throw _)
    assert(new File(tempDir, blockId.toString).length() === 12L)

    // Repeat the same lock-release check for removeDataByMap when disk lookup throws.
    val checksumConf = conf.clone().set(config.SHUFFLE_CHECKSUM_ENABLED, true)
    val removeResolver = new IndexShuffleBlockResolver(checksumConf, blockManager)
    val failFirstChecksumLookup = new AtomicBoolean(true)
    doAnswer { (invocation: InvocationOnMock) =>
      if (failFirstChecksumLookup.compareAndSet(true, false)) {
        throw new IOException("simulated local disk failure")
      }
      new File(tempDir, invocation.getArguments.head.toString)
    }.when(diskBlockManager).getFile(any[String])

    intercept[IOException] {
      removeResolver.removeDataByMap(shuffleId, mapId)
    }

    val removeErr = new AtomicReference[Throwable]()
    val tRemove = new Thread("reacquire-after-remove-error") {
      override def run(): Unit = {
        try {
          removeResolver.removeDataByMap(shuffleId, mapId)
        } catch {
          case t: Throwable => removeErr.set(t)
        }
      }
    }
    tRemove.start()
    tRemove.join(10000)
    assert(!tRemove.isAlive, "Map lock was not released after removeDataByMap failure")
    Option(removeErr.get()).foreach(throw _)
  }

  test("writeMetadataFileAndCommit and removeDataByMap handle extreme negative IDs") {
    val resolver = new IndexShuffleBlockResolver(conf, blockManager)
    // (0, Long.MinValue) yields hash == Int.MinValue; (-1, -1L) tests negative shuffle/map IDs.
    Seq((0, Long.MinValue), (-1, -1L)).foreach { case (shuffleId, mapId) =>
      val dataTmp = File.createTempFile("shuffle-neg", null, tempDir)
      Utils.tryWithResource(new FileOutputStream(dataTmp)) { out =>
        out.write(new Array[Byte](16))
      }
      resolver.writeMetadataFileAndCommit(
        shuffleId, mapId, Array[Long](8, 8), Array.empty, dataTmp)
      val dataFile = new File(tempDir, ShuffleDataBlockId(shuffleId, mapId, 0).toString)
      val indexFile = new File(tempDir, ShuffleIndexBlockId(shuffleId, mapId, 0).toString)
      assert(dataFile.exists() && dataFile.length() === 16L)
      assert(indexFile.exists() && indexFile.length() === 24L)

      resolver.removeDataByMap(shuffleId, mapId)
      assert(!dataFile.exists())
      assert(!indexFile.exists())
    }
  }

  test("LocalDiskShuffleExecutorComponents reuses SparkEnv IndexShuffleBlockResolver") {
    val shuffleId = 7
    val mapId = 9L
    val inCommitCritical = new AtomicBoolean(false)
    val sawOverlap = new AtomicBoolean(false)
    val commitInLock = new CountDownLatch(1)
    val removeStarted = new CountDownLatch(1)
    val indexEntered = new AtomicBoolean(false)
    val t2Ref = new AtomicReference[Thread]()

    doAnswer { (invocation: InvocationOnMock) =>
      invocation.getArguments.head match {
        case id @ ShuffleIndexBlockId(`shuffleId`, `mapId`, _) =>
          new File(tempDir, id.toString) {
            override def length(): Long = {
              if (indexEntered.compareAndSet(false, true)) {
                inCommitCritical.set(true)
                try {
                  commitInLock.countDown()
                  assert(removeStarted.await(10, TimeUnit.SECONDS))
                  waitUntilBlockedOnLock(t2Ref.get(), () => sawOverlap.get())
                  super.length()
                } finally {
                  inCommitCritical.set(false)
                }
              } else {
                super.length()
              }
            }
          }
        case id @ ShuffleDataBlockId(`shuffleId`, `mapId`, _) =>
          new File(tempDir, id.toString) {
            override def exists(): Boolean = {
              if (inCommitCritical.get()) {
                sawOverlap.set(true)
              }
              super.exists()
            }
          }
        case id =>
          new File(tempDir, id.toString)
      }
    }.when(diskBlockManager).getFile(any[BlockId])

    val testConf = conf.clone().set(config.SHUFFLE_CHECKSUM_ENABLED, false)
    // Match SortShuffleManager's constructor where _blockManager is null and resolved via SparkEnv.
    val envResolver = new IndexShuffleBlockResolver(testConf)
    // Mock SparkEnv to supply blockManager and shuffleBlockResolver without starting SparkContext.
    val mockEnv = mock(classOf[SparkEnv])
    when(mockEnv.blockManager).thenReturn(blockManager)
    when(mockEnv.shuffleBlockResolver).thenReturn(Some(envResolver))

    val prevEnv = SparkEnv.get
    SparkEnv.set(mockEnv)
    try {
      val components = new LocalDiskShuffleExecutorComponents(testConf)
      components.initializeExecutor(appId, "0", Collections.emptyMap())
      val writer = components.createMapOutputWriter(shuffleId, mapId, 2)
      val partWriter = writer.getPartitionWriter(0)
      Utils.tryWithResource(partWriter.openStream()) { out =>
        out.write(new Array[Byte](12))
      }

      val err1 = new AtomicReference[Throwable]()
      val err2 = new AtomicReference[Throwable]()
      val t1 = new Thread("components-commit") {
        override def run(): Unit = {
          try {
            writer.commitAllPartitions(Array.empty)
          } catch {
            case t: Throwable => err1.set(t)
          } finally {
            commitInLock.countDown()
          }
        }
      }
      val t2 = new Thread("env-resolver-remove") {
        override def run(): Unit = {
          try {
            removeStarted.countDown()
            envResolver.removeDataByMap(shuffleId, mapId)
          } catch {
            case t: Throwable => err2.set(t)
          }
        }
      }
      t2Ref.set(t2)

      runSerialized(t1, err1, commitInLock, t2, err2, removeStarted)

      assert(!sawOverlap.get())
      assert(!new File(tempDir, ShuffleDataBlockId(shuffleId, mapId, 0).toString).exists())
      assert(!new File(tempDir, ShuffleIndexBlockId(shuffleId, mapId, 0).toString).exists())

      // Mock a distinct BlockManager to verify fallback when env resolver binds another manager.
      val otherBm = mock(classOf[BlockManager])
      val otherResolver = new IndexShuffleBlockResolver(testConf, otherBm)
      when(mockEnv.shuffleBlockResolver).thenReturn(Some(otherResolver))
      val fallbackOtherBm = new LocalDiskShuffleExecutorComponents(testConf)
      fallbackOtherBm.initializeExecutor(appId, "0", Collections.emptyMap())
      assert(fallbackOtherBm.createMapOutputWriter(shuffleId, mapId + 3, 1) != null)
      verify(otherBm, never()).diskBlockManager

      // Verify fallback creation when SparkEnv has no IndexShuffleBlockResolver or throws UOE.
      when(mockEnv.shuffleBlockResolver).thenReturn(None)
      val fallbackNone = new LocalDiskShuffleExecutorComponents(testConf)
      fallbackNone.initializeExecutor(appId, "0", Collections.emptyMap())
      assert(fallbackNone.createMapOutputWriter(shuffleId, mapId + 1, 1) != null)

      when(mockEnv.shuffleBlockResolver).thenThrow(new UnsupportedOperationException("no resolver"))
      val fallbackUoe = new LocalDiskShuffleExecutorComponents(testConf)
      fallbackUoe.initializeExecutor(appId, "0", Collections.emptyMap())
      assert(fallbackUoe.createMapOutputWriter(shuffleId, mapId + 2, 1) != null)
    } finally {
      SparkEnv.set(prevEnv)
    }
  }

  test("putShuffleBlockAsStream onComplete is serialized with writeMetadataFileAndCommit") {
    val shuffleId = 1
    Seq(
      (ShuffleDataBlockId(shuffleId, 2L, 0), 2L),
      (ShuffleIndexBlockId(shuffleId, 3L, 0), 3L)
    ).foreach { case (blockId, mapId) =>
      val inCommitCritical = new AtomicBoolean(false)
      val sawOverlap = new AtomicBoolean(false)
      val commitInLock = new CountDownLatch(1)
      val migrateBeforeLock = new CountDownLatch(1)
      val indexEntered = new AtomicBoolean(false)
      val wrapNextTempFile = new AtomicBoolean(true)
      val t2Ref = new AtomicReference[Thread]()

      doAnswer { (invocation: InvocationOnMock) =>
        invocation.getArguments.head match {
          case id @ ShuffleIndexBlockId(`shuffleId`, `mapId`, _) =>
            new File(tempDir, id.toString) {
              override def length(): Long = {
                if (indexEntered.compareAndSet(false, true)) {
                  inCommitCritical.set(true)
                  try {
                    commitInLock.countDown()
                    assert(migrateBeforeLock.await(10, TimeUnit.SECONDS))
                    waitUntilBlockedOnLock(t2Ref.get(), () => sawOverlap.get())
                    super.length()
                  } finally {
                    inCommitCritical.set(false)
                  }
                } else {
                  super.length()
                }
              }
            }
          case id =>
            new File(tempDir, id.toString)
        }
      }.when(diskBlockManager).getFile(any[BlockId])

      doAnswer { (invocationOnMock: InvocationOnMock) =>
        val file = invocationOnMock.getArguments()(0).asInstanceOf[File]
        val tmp = Utils.tempFileWith(file)
        if (wrapNextTempFile.compareAndSet(true, false)) {
          new File(tmp.getPath) {
            override def length(): Long = {
              migrateBeforeLock.countDown()
              super.length()
            }

            override def renameTo(dest: File): Boolean = {
              if (inCommitCritical.get()) {
                sawOverlap.set(true)
              }
              super.renameTo(dest)
            }
          }
        } else {
          tmp
        }
      }.when(diskBlockManager).createTempFileWith(any(classOf[File]))

      val resolver = new IndexShuffleBlockResolver(conf, blockManager)
      val dataTmp = File.createTempFile(s"shuffle-${blockId.name}", null, tempDir)
      Utils.tryWithResource(new FileOutputStream(dataTmp)) { out =>
        out.write(new Array[Byte](30))
      }
      val cb = resolver.putShuffleBlockAsStream(blockId, null)
      val cbDone = new AtomicBoolean(false)
      val err1 = new AtomicReference[Throwable]()
      val err2 = new AtomicReference[Throwable]()

      try {
        cb.onData("stream1", ByteBuffer.wrap(Array.fill[Byte](32)(3)))
        val t1 = new Thread(s"commit-vs-migrate-1-${blockId.name}") {
          override def run(): Unit = {
            try {
              resolver.writeMetadataFileAndCommit(
                shuffleId, mapId, Array[Long](10, 20), Array.empty, dataTmp)
            } catch {
              case t: Throwable => err1.set(t)
            } finally {
              commitInLock.countDown()
            }
          }
        }
        val t2 = new Thread(s"commit-vs-migrate-2-${blockId.name}") {
          override def run(): Unit = {
            try {
              cb.onComplete("stream1")
              cbDone.set(true)
            } catch {
              case t: Throwable => err2.set(t)
            } finally {
              migrateBeforeLock.countDown()
            }
          }
        }
        t2Ref.set(t2)

        runSerialized(t1, err1, commitInLock, t2, err2, migrateBeforeLock)
      } finally {
        if (!cbDone.get()) cb.onFailure("stream1", new RuntimeException("cleanup"))
      }

      assert(!sawOverlap.get())
      assert(new File(tempDir, blockId.toString).length() === 32L)
    }
  }

  test("putShuffleBlockAsStream onComplete releases map lock before acquiring mapTaskIds") {
    val shuffleId = 1
    val mapId = 5L
    val blockId = ShuffleDataBlockId(shuffleId, mapId, 0)
    val renamed = new CountDownLatch(1)
    val holdingMapTaskIds = new CountDownLatch(1)
    val readyForRemove = new CountDownLatch(1)

    doAnswer { (invocationOnMock: InvocationOnMock) =>
      val file = invocationOnMock.getArguments()(0).asInstanceOf[File]
      val tmp = Utils.tempFileWith(file)
      new File(tmp.getPath) {
        override def renameTo(dest: File): Boolean = {
          val ok = super.renameTo(dest)
          renamed.countDown()
          ok
        }
      }
    }.when(diskBlockManager).createTempFileWith(any(classOf[File]))

    val resolver = new IndexShuffleBlockResolver(conf, blockManager)
    val mapTaskIds = resolver.taskIdMapsForShuffle.computeIfAbsent(
      shuffleId, _ => new OpenHashSet[Long](8))
    val cb = resolver.putShuffleBlockAsStream(blockId, null)
    val cbDone = new AtomicBoolean(false)
    val holdErr = new AtomicReference[Throwable]()
    val migrateErr = new AtomicReference[Throwable]()

    val tHold = new Thread("hold-mapTaskIds-and-remove") {
      override def run(): Unit = {
        try {
          mapTaskIds.synchronized {
            holdingMapTaskIds.countDown()
            assert(readyForRemove.await(10, TimeUnit.SECONDS))
            resolver.removeDataByMap(shuffleId, mapId)
          }
        } catch {
          case t: Throwable => holdErr.set(t)
        } finally {
          holdingMapTaskIds.countDown()
        }
      }
    }
    val tMigrate = new Thread("migrate-onComplete-lock-order") {
      override def run(): Unit = {
        try {
          cb.onComplete("stream1")
          cbDone.set(true)
        } catch {
          case t: Throwable => migrateErr.set(t)
        } finally {
          renamed.countDown()
        }
      }
    }

    try {
      cb.onData("stream1", ByteBuffer.wrap(Array.fill[Byte](16)(4)))
      tHold.start()
      assert(holdingMapTaskIds.await(10, TimeUnit.SECONDS))
      Option(holdErr.get()).foreach(throw _)

      tMigrate.start()
      assert(renamed.await(10, TimeUnit.SECONDS))
      Option(migrateErr.get()).foreach(throw _)
      // Wait until onComplete blocks on mapTaskIds.synchronized, then trigger removeDataByMap
      // while mapTaskIds is still held (matching SortShuffleManager.unregisterShuffle).
      waitUntilBlockedOnLock(tMigrate, () => false)
      readyForRemove.countDown()
    } finally {
      readyForRemove.countDown()
      try {
        joinAndCheck(tHold, holdErr, tMigrate, migrateErr)
      } finally {
        if (!cbDone.get()) cb.onFailure("stream1", new RuntimeException("cleanup"))
      }
    }

    assert(!new File(tempDir, blockId.toString).exists())
    assert(mapTaskIds.contains(mapId))
  }
}

class SslIndexShuffleBlockResolverSuite extends IndexShuffleBlockResolverSuite {
  override def createSparkConf(): SparkConf = {
    SslTestUtils.updateWithSSLConfig(super.createSparkConf())
  }
}
