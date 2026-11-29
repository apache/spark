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

package org.apache.spark.deploy.history

import java.io.{File, IOException}
import java.util.concurrent.{CountDownLatch, FutureTask, TimeUnit}

import scala.concurrent.duration._

import org.mockito.AdditionalAnswers
import org.mockito.ArgumentMatchers.{anyBoolean, anyLong, eq => meq}
import org.mockito.Mockito.{doAnswer, spy}
import org.scalatest.BeforeAndAfter
import org.scalatest.concurrent.Eventually

import org.apache.spark.{SparkConf, SparkFunSuite}
import org.apache.spark.internal.config.History._
import org.apache.spark.internal.config.History.HybridStoreDiskBackend
import org.apache.spark.status.KVUtils
import org.apache.spark.tags.ExtendedLevelDBTest
import org.apache.spark.util.{Clock, ManualClock, ShutdownHookManager, Utils}
import org.apache.spark.util.kvstore.KVStore

abstract class HistoryServerDiskManagerSuite extends SparkFunSuite with BeforeAndAfter
  with Eventually {

  protected def backend: HybridStoreDiskBackend.Value

  protected def extension: String

  protected def conf: SparkConf = new SparkConf()
    .set(HYBRID_STORE_DISK_BACKEND, backend.toString)

  private def doReturn(value: Any) = org.mockito.Mockito.doReturn(value, Seq.empty: _*)

  private val MAX_USAGE = 3L

  private var testDir: File = _
  private var store: KVStore = _

  before {
    testDir = Utils.createTempDir()
    store = KVUtils.open(new File(testDir, "listing"), "test", conf, live = false)
  }

  after {
    store.close()
    if (testDir != null) {
      Utils.deleteRecursively(testDir)
    }
  }

  private def mockManager(clock: Clock = new ManualClock()): HistoryServerDiskManager = {
    val conf = new SparkConf().set(MAX_LOCAL_DISK_USAGE, MAX_USAGE)
    val manager = spy[HistoryServerDiskManager](
      new HistoryServerDiskManager(conf, testDir, store, clock))
    doAnswer(AdditionalAnswers.returnsFirstArg[Long]()).when(manager)
      .approximateSize(anyLong(), anyBoolean())
    manager
  }

  /**
   * Waits until `thread` is blocked on the lock another thread holds, or has finished, which
   * lets a regression that no longer takes the lock fail fast instead of timing out.
   */
  private def awaitBlockedOrDone(thread: Thread): Unit = {
    eventually(timeout(10.seconds), interval(10.millis)) {
      assert(Set(Thread.State.BLOCKED, Thread.State.TERMINATED).contains(thread.getState))
    }
  }

  /** Commits a store of size 2 for app1 and releases it, so it stays on disk and evictable. */
  private def commitIdleStore(manager: HistoryServerDiskManager): File = {
    val lease = manager.lease(2)
    doReturn(2L).when(manager).sizeOf(meq(lease.tmpPath))
    val dst = lease.commit("app1", None)
    doReturn(2L).when(manager).sizeOf(meq(dst))
    manager.release("app1", None)
    assert(manager.committed() === 2)
    dst
  }

  private case class ParkedRelease(thread: Thread, task: FutureTask[Unit], resume: CountDownLatch)

  /**
   * Runs release(delete = true) for app1 on its own thread, and returns once it is parked inside
   * sizeOf(dst), i.e. after it decided to deduct the store but before it deleted it.
   */
  private def parkReleaseInSizeOf(manager: HistoryServerDiskManager, dst: File): ParkedRelease = {
    val parked = new CountDownLatch(1)
    val resume = new CountDownLatch(1)
    val task = new FutureTask[Unit](() => manager.release("app1", None, delete = true))
    val thread = new Thread(task)
    doAnswer(_ => {
      // Only park the release thread; on the pre-fix code, openStore() also measures the store.
      if (Thread.currentThread() eq thread) {
        parked.countDown()
        resume.await(10, TimeUnit.SECONDS)
      }
      2L
    }).when(manager).sizeOf(meq(dst))
    thread.start()
    assert(parked.await(10, TimeUnit.SECONDS))
    ParkedRelease(thread, task, resume)
  }

  test("SPARK-56252: finished leases unregister temporary directories") {
    val manager = mockManager()
    val committed = manager.lease(1)
    assert(ShutdownHookManager.hasShutdownDeleteDir(committed.tmpPath))
    doReturn(1L).when(manager).sizeOf(meq(committed.tmpPath))
    val store = committed.commit("committed", None)
    assert(store.isDirectory)
    assert(!ShutdownHookManager.hasShutdownDeleteDir(committed.tmpPath))

    val rolledBack = manager.lease(1)
    assert(ShutdownHookManager.hasShutdownDeleteDir(rolledBack.tmpPath))
    rolledBack.rollback()
    assert(!rolledBack.tmpPath.exists())
    assert(!ShutdownHookManager.hasShutdownDeleteDir(rolledBack.tmpPath))
  }

  test("leasing space") {
    val manager = mockManager()

    // Lease all available space.
    val leaseA = manager.lease(1)
    val leaseB = manager.lease(1)
    val leaseC = manager.lease(1)
    assert(manager.free() === 0)

    // Revert one lease, get another one.
    leaseA.rollback()
    assert(manager.free() > 0)
    assert(!leaseA.tmpPath.exists())

    val leaseD = manager.lease(1)
    assert(manager.free() === 0)

    // Committing B should bring the "used" space up to 4, so there shouldn't be space left yet.
    doReturn(2L).when(manager).sizeOf(meq(leaseB.tmpPath))
    val dstB = leaseB.commit("app2", None)
    assert(manager.free() === 0)
    assert(manager.committed() === 2)

    // Rollback C and D, now there should be 1 left.
    leaseC.rollback()
    leaseD.rollback()
    assert(manager.free() === 1)

    // Release app 2 to make it available for eviction.
    doReturn(2L).when(manager).sizeOf(meq(dstB))
    manager.release("app2", None)
    assert(manager.committed() === 2)

    // Emulate an updated event log by replacing the store for lease B. Lease 1, and commit with
    // size 3.
    val leaseE = manager.lease(1)
    doReturn(3L).when(manager).sizeOf(meq(leaseE.tmpPath))
    val dstE = leaseE.commit("app2", None)
    assert(dstE === dstB)
    assert(dstE.exists())
    doReturn(3L).when(manager).sizeOf(meq(dstE))
    assert(!leaseE.tmpPath.exists())
    assert(manager.free() === 0)
    manager.release("app2", None)
    assert(manager.committed() === 3)

    // Try a big lease that should cause the released app to be evicted.
    val leaseF = manager.lease(6)
    assert(!dstB.exists())
    assert(manager.free() === 0)
    assert(manager.committed() === 0)

    // Leasing when no free space is available should still be allowed.
    manager.lease(1)
    assert(manager.free() === 0)
  }

  test("tracking active stores") {
    val manager = mockManager()

    // Lease and commit space for app 1, making it active.
    val leaseA = manager.lease(2)
    assert(manager.free() === 1)
    doReturn(2L).when(manager).sizeOf(leaseA.tmpPath)
    assert(manager.openStore("appA", None).isEmpty)
    val dstA = leaseA.commit("appA", None)

    // Create a new lease. Leases are always granted, but this shouldn't cause app1's store
    // to be deleted.
    val leaseB = manager.lease(2)
    assert(dstA.exists())

    // Trying to commit on top of an active application should fail.
    intercept[IllegalArgumentException] {
      leaseB.commit("appA", None)
    }

    leaseB.rollback()

    // Close appA with an updated size, then create a new lease. Now the app's directory should be
    // deleted.
    doReturn(3L).when(manager).sizeOf(dstA)
    manager.release("appA", None)
    assert(manager.free() === 0)

    val leaseC = manager.lease(1)
    assert(!dstA.exists())
    leaseC.rollback()

    assert(manager.openStore("appA", None).isEmpty)
  }

  test("approximate size heuristic") {
    val manager = new HistoryServerDiskManager(new SparkConf(false), testDir, store,
      new ManualClock())
    assert(manager.approximateSize(50L, false) < 50L)
    assert(manager.approximateSize(50L, true) > 50L)
  }

  test("SPARK-32024: update ApplicationStoreInfo.size during initializing") {
    val manager = mockManager()
    val leaseA = manager.lease(2)
    doReturn(3L).when(manager).sizeOf(meq(leaseA.tmpPath))
    val dstPathA = manager.appStorePath("app1", None)
    doReturn(3L).when(manager).sizeOf(meq(dstPathA))
    val dstA = leaseA.commit("app1", None)
    assert(manager.free() === 0)
    assert(manager.committed() === 3)
    // Listing store tracks dstA now.
    assert(store.read(classOf[ApplicationStoreInfo], dstA.getAbsolutePath).size === 3)

    // Simulate: service restarts, new disk manager (manager1) is initialized.
    val manager1 = mockManager()
    // Simulate: event KVstore compaction before restart, directory size reduces.
    doReturn(2L).when(manager1).sizeOf(meq(dstA))
    doReturn(2L).when(manager1).sizeOf(meq(new File(testDir, "apps")))
    manager1.initialize()
    // "ApplicationStoreInfo.size" is updated for dstA.
    assert(store.read(classOf[ApplicationStoreInfo], dstA.getAbsolutePath).size === 2)
    assert(manager1.free() === 1)
    // If "ApplicationStoreInfo.size" is not correctly updated, "IllegalStateException"
    // would be thrown.
    val leaseB = manager1.lease(2)
    assert(manager1.free() === 1)
    doReturn(2L).when(manager1).sizeOf(meq(leaseB.tmpPath))
    val dstPathB = manager.appStorePath("app2", None)
    doReturn(2L).when(manager1).sizeOf(meq(dstPathB))
    val dstB = leaseB.commit("app2", None)
    assert(manager1.committed() === 2)
    // Listing store tracks dstB only, dstA is evicted by "makeRoom()".
    assert(store.read(classOf[ApplicationStoreInfo], dstB.getAbsolutePath).size === 2)

    val manager2 = mockManager()
    // Simulate: cache entities are written after replaying, directory size increases.
    doReturn(3L).when(manager2).sizeOf(meq(dstB))
    doReturn(3L).when(manager2).sizeOf(meq(new File(testDir, "apps")))
    manager2.initialize()
    // "ApplicationStoreInfo.size" is updated for dstB.
    assert(store.read(classOf[ApplicationStoreInfo], dstB.getAbsolutePath).size === 3)
    assert(manager2.free() === 0)
    val leaseC = manager2.lease(2)
    doReturn(2L).when(manager2).sizeOf(meq(leaseC.tmpPath))
    val dstPathC = manager.appStorePath("app3", None)
    doReturn(2L).when(manager2).sizeOf(meq(dstPathC))
    val dstC = leaseC.commit("app3", None)
    assert(manager2.free() === 1)
    assert(manager2.committed() === 2)
    // Listing store tracks dstC only, dstB is evicted by "makeRoom()".
    assert(store.read(classOf[ApplicationStoreInfo], dstC.getAbsolutePath).size === 2)
  }

  test("SPARK-56044: release with delete cleans up store when app is not in active map") {
    val manager = mockManager()
    val leaseA = manager.lease(2)
    doReturn(2L).when(manager).sizeOf(meq(leaseA.tmpPath))
    val dstPathA = manager.appStorePath("app1", None)
    doReturn(2L).when(manager).sizeOf(meq(dstPathA))
    val dst = leaseA.commit("app1", None)
    assert(dst.exists())
    assert(manager.committed() === 2)

    // Release without deleting; the store remains on disk and in the listing.
    doReturn(2L).when(manager).sizeOf(meq(dst))
    manager.release("app1", None)
    assert(dst.exists())
    assert(manager.committed() === 2)

    // Simulate: service restarts, new disk manager is initialized with an empty active map.
    val manager2 = mockManager()
    doReturn(2L).when(manager2).sizeOf(meq(dst))
    doReturn(2L).when(manager2).sizeOf(meq(new File(testDir, "apps")))
    manager2.initialize()
    assert(dst.exists())
    assert(store.read(classOf[ApplicationStoreInfo], dst.getAbsolutePath).size === 2)

    // Delete via release; the app was never opened in manager2 so it is not in the active map.
    manager2.release("app1", None, delete = true)
    assert(!dst.exists())
    assert(!store.view(classOf[ApplicationStoreInfo]).iterator().hasNext)
    assert(manager2.committed() === 0)
    assert(manager2.free() === MAX_USAGE)
  }

  test("SPARK-58985: release with delete is atomic with openStore") {
    val manager = mockManager()
    val dst = commitIdleStore(manager)

    val release = parkReleaseInSizeOf(manager, dst)
    val openStoreTask = new FutureTask[Option[File]](() => manager.openStore("app1", None))
    val openStoreThread = new Thread(openStoreTask)
    try {
      openStoreThread.start()
      awaitBlockedOrDone(openStoreThread)
    } finally {
      release.resume.countDown()
    }
    release.task.get(10, TimeUnit.SECONDS)

    // release() holds the lock until the store is deleted, so openStore() must not hand out the
    // path, and the size is deducted exactly once.
    assert(openStoreTask.get(10, TimeUnit.SECONDS).isEmpty)
    assert(manager.committed() === 0)
    assert(!dst.exists())
  }

  test("SPARK-58985: makeRoom is atomic with release") {
    val manager = mockManager()
    val dst = commitIdleStore(manager)

    // Run a lease() that has to evict the store while release() is deleting it.
    val release = parkReleaseInSizeOf(manager, dst)
    val leaseTask = new FutureTask[Unit](() => manager.lease(2))
    val leaseThread = new Thread(leaseTask)
    try {
      leaseThread.start()
      awaitBlockedOrDone(leaseThread)
    } finally {
      release.resume.countDown()
    }
    release.task.get(10, TimeUnit.SECONDS)
    leaseTask.get(10, TimeUnit.SECONDS)

    // release() deleted the store first, so makeRoom() found nothing left to deduct.
    assert(manager.committed() === 0)
    assert(!dst.exists())
    assert(manager.free() === 1)
  }

  test("SPARK-58985: makeRoom deducts a store deleted out of band") {
    val manager = mockManager()
    val dst = commitIdleStore(manager)
    Utils.deleteRecursively(dst)

    // The store is still counted and listed, so evicting it must deduct its size.
    manager.lease(2)
    assert(manager.committed() === 0)
    assert(!store.view(classOf[ApplicationStoreInfo]).iterator().hasNext)
  }

  test("SPARK-58985: commit deducts a store deleted out of band") {
    val manager = mockManager()
    val dst = commitIdleStore(manager)
    Utils.deleteRecursively(dst)

    // A lease that fits without evicting anything, so commit() meets the leftover entry itself.
    val lease = manager.lease(1)
    doReturn(1L).when(manager).sizeOf(meq(lease.tmpPath))
    assert(lease.commit("app1", None) === dst)
    assert(manager.committed() === 1)
    assert(store.read(classOf[ApplicationStoreInfo], dst.getAbsolutePath).size === 1)
  }

  test("SPARK-58985: commit is atomic with release") {
    // updateApplicationStoreInfo() reads the clock after commit() has moved the store into
    // place; park commit() there and run release() concurrently.
    val inCommit = new CountDownLatch(1)
    val resumeCommit = new CountDownLatch(1)
    val manager = mockManager(new ManualClock() {
      override def getTimeMillis(): Long = {
        inCommit.countDown()
        resumeCommit.await(10, TimeUnit.SECONDS)
        super.getTimeMillis()
      }
    })
    val lease = manager.lease(2)
    doReturn(2L).when(manager).sizeOf(meq(lease.tmpPath))
    val dst = manager.appStorePath("app1", None)
    doReturn(2L).when(manager).sizeOf(meq(dst))

    val commitTask = new FutureTask[File](() => lease.commit("app1", None))
    val commitThread = new Thread(commitTask)
    val releaseTask = new FutureTask[Unit](() => manager.release("app1", None, delete = true))
    val releaseThread = new Thread(releaseTask)
    try {
      commitThread.start()
      assert(inCommit.await(10, TimeUnit.SECONDS))
      releaseThread.start()
      awaitBlockedOrDone(releaseThread)
    } finally {
      resumeCommit.countDown()
    }
    commitTask.get(10, TimeUnit.SECONDS)
    releaseTask.get(10, TimeUnit.SECONDS)

    // release() cannot see the store until commit() has registered it, so it deducts the size
    // exactly once; the provider's own release of the committed store then finds nothing left.
    assert(manager.committed() === 0)
    assert(!dst.exists())
    manager.release("app1", None, delete = true)
    assert(manager.committed() === 0)
  }

  test("SPARK-59439: a failed commit rename does not double-release the lease") {
    val manager = mockManager()

    // Reserve space for a store, then make the rename in commit() fail by removing the source
    // directory. commit() releases the lease reservation before the rename, so a failure there
    // must not let the caller's rollback() deduct the reservation a second time.
    val lease = manager.lease(2)
    doReturn(2L).when(manager).sizeOf(meq(lease.tmpPath))
    Utils.deleteRecursively(lease.tmpPath)

    intercept[IOException] {
      lease.commit("app1", None)
    }
    // The caller rolls the lease back after the failed commit, as FsHistoryProvider does.
    lease.rollback()

    // The leased reservation was returned exactly once: the current (leased) usage is back to
    // zero, not negative, so the full capacity is free again. committed() is untouched here.
    assert(manager.free() === MAX_USAGE)

    // Accounting is intact, so a subsequent lease and commit still succeed.
    val lease2 = manager.lease(2)
    doReturn(2L).when(manager).sizeOf(meq(lease2.tmpPath))
    val dst = lease2.commit("app1", None)
    assert(dst.isDirectory())
    assert(manager.committed() === 2)
  }

  test("SPARK-38095: appStorePath should use backend extensions") {
    val conf = new SparkConf().set(HYBRID_STORE_DISK_BACKEND, backend.toString)
    val manager = new HistoryServerDiskManager(conf, testDir, store, new ManualClock())
    assert(manager.appStorePath("appId", None).getName.endsWith(extension))
  }

  test("appStorePath neutralizes path traversal in log-derived app and attempt ids") {
    val conf = new SparkConf().set(HYBRID_STORE_DISK_BACKEND, backend.toString)
    val manager = new HistoryServerDiskManager(conf, testDir, store, new ManualClock())
    val appsDir = new File(testDir, "apps").getCanonicalFile

    // Legitimate cluster-manager-generated ids keep their store name.
    assert(manager.appStorePath("app-20260811120000-0001", Some("1")).getName ===
      "app-20260811120000-0001_1" + extension)

    // Reject the non-standard paths
    Seq("../listing", "..", "../../tmp/evil", "a/b").foreach { appId =>
      val storePath = manager.appStorePath(appId, Some("../1"))
      assert(storePath.getCanonicalFile.getParentFile === appsDir,
        s"appId '$appId' escaped the store directory: $storePath")
    }
  }
}

@ExtendedLevelDBTest
class HistoryServerDiskManagerUseLevelDBSuite extends HistoryServerDiskManagerSuite {
  override protected def backend: HybridStoreDiskBackend.Value = HybridStoreDiskBackend.LEVELDB
  override protected def extension: String = ".ldb"
}

class HistoryServerDiskManagerUseRocksDBSuite extends HistoryServerDiskManagerSuite {
  override protected def backend: HybridStoreDiskBackend.Value = HybridStoreDiskBackend.ROCKSDB
  override protected def extension: String = ".rdb"
}
