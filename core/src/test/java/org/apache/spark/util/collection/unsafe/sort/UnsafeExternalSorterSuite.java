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

package org.apache.spark.util.collection.unsafe.sort;

import java.io.Closeable;
import java.io.File;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.LinkedList;
import java.util.List;
import java.util.UUID;

import scala.Option$;
import scala.Tuple2$;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import org.apache.spark.SparkConf;
import org.apache.spark.TaskContext;
import org.apache.spark.TaskContext$;
import org.apache.spark.executor.ShuffleWriteMetrics;
import org.apache.spark.executor.TaskMetrics;
import org.apache.spark.internal.config.package$;
import org.apache.spark.memory.MemoryConsumer;
import org.apache.spark.memory.MemoryMode;
import org.apache.spark.memory.TestMemoryManager;
import org.apache.spark.memory.TaskMemoryManager;
import org.apache.spark.serializer.JavaSerializer;
import org.apache.spark.serializer.SerializerInstance;
import org.apache.spark.serializer.SerializerManager;
import org.apache.spark.storage.*;
import org.apache.spark.unsafe.Platform;
import org.apache.spark.util.Utils;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Answers.RETURNS_SMART_NULLS;
import static org.mockito.Mockito.*;

public class UnsafeExternalSorterSuite {

  private final SparkConf conf = new SparkConf();

  final LinkedList<File> spillFilesCreated = new LinkedList<>();
  final TestMemoryManager memoryManager =
    new TestMemoryManager(conf.clone().set(package$.MODULE$.MEMORY_OFFHEAP_ENABLED(), false));
  final TaskMemoryManager taskMemoryManager = new TaskMemoryManager(memoryManager, 0);
  final SerializerManager serializerManager = new SerializerManager(
    new JavaSerializer(conf),
    conf.clone().set(package$.MODULE$.SHUFFLE_SPILL_COMPRESS(), false));
  // Use integer comparison for comparing prefixes (which are partition ids, in this case)
  final PrefixComparator prefixComparator = PrefixComparators.LONG;
  // Since the key fits within the 8-byte prefix, we don't need to do any record comparison, so
  // use a dummy comparator
  final RecordComparator recordComparator = new RecordComparator() {
    @Override
    public int compare(
      Object leftBaseObject,
      long leftBaseOffset,
      int leftBaseLength,
      Object rightBaseObject,
      long rightBaseOffset,
      int rightBaseLength) {
      return 0;
    }
  };

  File tempDir;
  @Mock(answer = RETURNS_SMART_NULLS) BlockManager blockManager;
  @Mock(answer = RETURNS_SMART_NULLS) DiskBlockManager diskBlockManager;
  @Mock(answer = RETURNS_SMART_NULLS) TaskContext taskContext;

  protected boolean shouldUseRadixSort() { return false; }

  private final long pageSizeBytes = conf.getSizeAsBytes(
          package$.MODULE$.BUFFER_PAGESIZE().key(), "4m");

  private final int spillElementsThreshold =
    (int) conf.get(package$.MODULE$.SHUFFLE_SPILL_NUM_ELEMENTS_FORCE_SPILL_THRESHOLD());

  private final long spillSizeThreshold =
    (long) conf.get(package$.MODULE$.SHUFFLE_SPILL_MAX_SIZE_FORCE_SPILL_THRESHOLD());


  @BeforeEach
  public void setUp() throws Exception {
    MockitoAnnotations.openMocks(this).close();
    tempDir = Utils.createTempDir(System.getProperty("java.io.tmpdir"), "unsafe-test");
    spillFilesCreated.clear();
    taskContext = mock(TaskContext.class);
    when(taskContext.taskMetrics()).thenReturn(new TaskMetrics());
    when(blockManager.diskBlockManager()).thenReturn(diskBlockManager);
    when(diskBlockManager.createTempLocalBlock()).thenAnswer(invocationOnMock -> {
      TempLocalBlockId blockId = new TempLocalBlockId(UUID.randomUUID());
      File file = File.createTempFile("spillFile", ".spill", tempDir);
      spillFilesCreated.add(file);
      return Tuple2$.MODULE$.apply(blockId, file);
    });
    when(blockManager.getDiskWriter(
      any(BlockId.class),
      any(File.class),
      any(SerializerInstance.class),
      anyInt(),
      any(ShuffleWriteMetrics.class))).thenAnswer(invocationOnMock -> {
        Object[] args = invocationOnMock.getArguments();

        return new DiskBlockObjectWriter(
          (File) args[1],
          serializerManager,
          (SerializerInstance) args[2],
          (Integer) args[3],
          false,
          (ShuffleWriteMetrics) args[4],
          (BlockId) args[0]
        );
      });
  }

  @AfterEach
  public void tearDown() {
    try {
      assertEquals(0L, taskMemoryManager.cleanUpAllAllocatedMemory());
    } finally {
      Utils.deleteRecursively(tempDir);
      tempDir = null;
    }
  }

  private void assertSpillFilesWereCleanedUp() {
    for (File spillFile : spillFilesCreated) {
      assertFalse(spillFile.exists(),
        "Spill file " + spillFile.getPath() + " was not cleaned up");
    }
  }

  private static void insertNumber(UnsafeExternalSorter sorter, int value) throws Exception {
    final int[] arr = new int[]{ value };
    sorter.insertRecord(arr, Platform.INT_ARRAY_OFFSET, 4, value, false);
  }

  private static void insertRecord(
      UnsafeExternalSorter sorter,
      int[] record,
      long prefix) throws IOException {
    sorter.insertRecord(record, Platform.INT_ARRAY_OFFSET, record.length * 4, prefix, false);
  }

  private UnsafeExternalSorter newSorter() throws IOException {
    return newSorter(serializerManager);
  }

  private UnsafeExternalSorter newSorter(SerializerManager manager) throws IOException {
    return UnsafeExternalSorter.create(
      taskMemoryManager,
      blockManager,
      manager,
      taskContext,
      () -> recordComparator,
      prefixComparator,
      /* initialSize */ 1024,
      pageSizeBytes,
      spillElementsThreshold,
      spillSizeThreshold,
      /* spillMergeFactor */ -1,
      shouldUseRadixSort());
  }

  @Test
  public void testSortingOnlyByPrefix() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    insertNumber(sorter, 5);
    insertNumber(sorter, 1);
    insertNumber(sorter, 3);
    assertEquals(0, taskContext.taskMetrics().diskSpillWriteTime());
    sorter.spill();
    long firstWriteTime = taskContext.taskMetrics().diskSpillWriteTime();
    // Each spill writes through a DiskBlockObjectWriter whose close flushes at least once to
    // the time tracking stream, so a non-empty spill always records a positive write time.
    assertTrue(taskContext.taskMetrics().diskBytesSpilled() > 0);
    assertTrue(firstWriteTime > 0);
    insertNumber(sorter, 4);
    sorter.spill();
    assertTrue(taskContext.taskMetrics().diskSpillWriteTime() > firstWriteTime);
    insertNumber(sorter, 2);

    UnsafeSorterIterator iter = sorter.getSortedIterator();

    for (int i = 1; i <= 5; i++) {
      iter.loadNext();
      assertEquals(i, iter.getKeyPrefix());
      assertEquals(4, iter.getRecordLength());
      assertEquals(i, Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()));
    }

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testSortingEmptyArrays() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    sorter.insertRecord(null, 0, 0, 0, false);
    sorter.insertRecord(null, 0, 0, 0, false);
    sorter.spill();
    sorter.insertRecord(null, 0, 0, 0, false);
    sorter.spill();
    sorter.insertRecord(null, 0, 0, 0, false);
    sorter.insertRecord(null, 0, 0, 0, false);

    UnsafeSorterIterator iter = sorter.getSortedIterator();

    for (int i = 1; i <= 5; i++) {
      iter.loadNext();
      assertEquals(0, iter.getKeyPrefix());
      assertEquals(0, iter.getRecordLength());
    }

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testSortTimeMetric() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    long prevSortTime = sorter.getSortTimeNanos();
    assertEquals(0, prevSortTime);

    sorter.insertRecord(null, 0, 0, 0, false);
    sorter.spill();
    assertTrue(sorter.getSortTimeNanos() > prevSortTime);
    prevSortTime = sorter.getSortTimeNanos();

    sorter.spill();  // no sort needed
    assertEquals(prevSortTime, sorter.getSortTimeNanos());

    sorter.insertRecord(null, 0, 0, 0, false);
    UnsafeSorterIterator iter = sorter.getSortedIterator();
    assertTrue(sorter.getSortTimeNanos() > prevSortTime);

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void spillingOccursInResponseToMemoryPressure() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    // This should be enough records to completely fill up a data page:
    final int numRecords = (int) (pageSizeBytes / (4 + 4));
    for (int i = 0; i < numRecords; i++) {
      insertNumber(sorter, numRecords - i);
    }
    assertEquals(1, sorter.getNumberOfAllocatedPages());
    memoryManager.markExecutionAsOutOfMemoryOnce();
    // The insertion of this record should trigger a spill:
    insertNumber(sorter, 0);
    // Ensure that spill files were created
    assertTrue(tempDir.listFiles().length >= 1);
    // Read back the sorted data:
    UnsafeSorterIterator iter = sorter.getSortedIterator();

    int i = 0;
    while (iter.hasNext()) {
      iter.loadNext();
      assertEquals(i, iter.getKeyPrefix());
      assertEquals(4, iter.getRecordLength());
      assertEquals(i, Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()));
      i++;
    }
    assertEquals(numRecords + 1, i);
    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testFillingPage() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    byte[] record = new byte[16];
    while (sorter.getNumberOfAllocatedPages() < 2) {
      sorter.insertRecord(record, Platform.BYTE_ARRAY_OFFSET, record.length, 0, false);
    }
    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void sortingRecordsThatExceedPageSize() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    final int[] largeRecord = new int[(int) pageSizeBytes + 16];
    Arrays.fill(largeRecord, 456);
    final int[] smallRecord = new int[100];
    Arrays.fill(smallRecord, 123);

    insertRecord(sorter, largeRecord, 456);
    sorter.spill();
    insertRecord(sorter, smallRecord, 123);
    sorter.spill();
    insertRecord(sorter, smallRecord, 123);
    insertRecord(sorter, largeRecord, 456);

    UnsafeSorterIterator iter = sorter.getSortedIterator();
    // Small record
    assertTrue(iter.hasNext());
    iter.loadNext();
    assertEquals(123, iter.getKeyPrefix());
    assertEquals(smallRecord.length * 4, iter.getRecordLength());
    assertEquals(123, Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()));
    // Small record
    assertTrue(iter.hasNext());
    iter.loadNext();
    assertEquals(123, iter.getKeyPrefix());
    assertEquals(smallRecord.length * 4, iter.getRecordLength());
    assertEquals(123, Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()));
    // Large record
    assertTrue(iter.hasNext());
    iter.loadNext();
    assertEquals(456, iter.getKeyPrefix());
    assertEquals(largeRecord.length * 4, iter.getRecordLength());
    assertEquals(456, Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()));
    // Large record
    assertTrue(iter.hasNext());
    iter.loadNext();
    assertEquals(456, iter.getKeyPrefix());
    assertEquals(largeRecord.length * 4, iter.getRecordLength());
    assertEquals(456, Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()));

    assertFalse(iter.hasNext());
    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void forcedSpillingWithReadIterator() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    long[] record = new long[100];
    int recordSize = record.length * 8;
    int n = (int) pageSizeBytes / recordSize * 3;
    for (int i = 0; i < n; i++) {
      record[0] = (long) i;
      sorter.insertRecord(record, Platform.LONG_ARRAY_OFFSET, recordSize, 0, false);
    }
    assertTrue(sorter.getNumberOfAllocatedPages() >= 2);
    UnsafeExternalSorter.SpillableIterator iter =
      (UnsafeExternalSorter.SpillableIterator) sorter.getSortedIterator();
    int lastv = 0;
    for (int i = 0; i < n / 3; i++) {
      iter.hasNext();
      iter.loadNext();
      assertEquals(i, Platform.getLong(iter.getBaseObject(), iter.getBaseOffset()));
      lastv = i;
    }
    assertTrue(iter.spill() > 0);
    assertEquals(0, iter.spill());
    assertEquals(lastv, Platform.getLong(iter.getBaseObject(), iter.getBaseOffset()));
    for (int i = n / 3; i < n; i++) {
      iter.hasNext();
      iter.loadNext();
      assertEquals(i, Platform.getLong(iter.getBaseObject(), iter.getBaseOffset()));
    }
    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void forcedSpillingNullsWithReadIterator() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    long[] record = new long[100];
    final int recordSize = record.length * 8;
    final int n = (int) pageSizeBytes / recordSize * 3;
    for (int i = 0; i < n; i++) {
      boolean isNull = i % 2 == 0;
      sorter.insertRecord(record, Platform.LONG_ARRAY_OFFSET, recordSize, 0, isNull);
    }
    assertTrue(sorter.getNumberOfAllocatedPages() >= 2);

    UnsafeExternalSorter.SpillableIterator iter =
            (UnsafeExternalSorter.SpillableIterator) sorter.getSortedIterator();
    final int numRecordsToReadBeforeSpilling = n / 3;
    for (int i = 0; i < numRecordsToReadBeforeSpilling; i++) {
      assertTrue(iter.hasNext());
      iter.loadNext();
    }

    assertTrue(iter.spill() > 0);
    assertEquals(0, iter.spill());

    for (int i = numRecordsToReadBeforeSpilling; i < n; i++) {
      assertTrue(iter.hasNext());
      iter.loadNext();
    }
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void forcedSpillingWithFullyReadIterator() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    long[] record = new long[100];
    final int recordSize = record.length * 8;
    final int n = (int) pageSizeBytes / recordSize * 3;
    for (int i = 0; i < n; i++) {
      record[0] = i;
      sorter.insertRecord(record, Platform.LONG_ARRAY_OFFSET, recordSize, 0, false);
    }
    assertTrue(sorter.getNumberOfAllocatedPages() >= 2);

    UnsafeExternalSorter.SpillableIterator iter =
            (UnsafeExternalSorter.SpillableIterator) sorter.getSortedIterator();
    for (int i = 0; i < n; i++) {
      assertTrue(iter.hasNext());
      iter.loadNext();
      assertEquals(i, Platform.getLong(iter.getBaseObject(), iter.getBaseOffset()));
    }
    assertFalse(iter.hasNext());

    assertTrue(iter.spill() > 0);
    assertEquals(0, iter.spill());
    assertEquals(n - 1, Platform.getLong(iter.getBaseObject(), iter.getBaseOffset()));
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void forcedSpillingWithNotReadIterator() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    long[] record = new long[100];
    int recordSize = record.length * 8;
    int n = (int) pageSizeBytes / recordSize * 3;
    for (int i = 0; i < n; i++) {
      record[0] = (long) i;
      sorter.insertRecord(record, Platform.LONG_ARRAY_OFFSET, recordSize, 0, false);
    }
    assertTrue(sorter.getNumberOfAllocatedPages() >= 2);
    UnsafeExternalSorter.SpillableIterator iter =
      (UnsafeExternalSorter.SpillableIterator) sorter.getSortedIterator();
    assertTrue(iter.spill() > 0);
    assertEquals(0, iter.spill());
    for (int i = 0; i < n; i++) {
      iter.hasNext();
      iter.loadNext();
      assertEquals(i, Platform.getLong(iter.getBaseObject(), iter.getBaseOffset()));
    }
    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void forcedSpillingWithoutComparator() throws Exception {
    final UnsafeExternalSorter sorter = UnsafeExternalSorter.create(
      taskMemoryManager,
      blockManager,
      serializerManager,
      taskContext,
      null,
      null,
      /* initialSize */ 1024,
      pageSizeBytes,
      spillElementsThreshold,
      spillSizeThreshold,
      /* spillMergeFactor */ -1,
      shouldUseRadixSort());
    long[] record = new long[100];
    int recordSize = record.length * 8;
    int n = (int) pageSizeBytes / recordSize * 3;
    int batch = n / 4;
    for (int i = 0; i < n; i++) {
      record[0] = (long) i;
      sorter.insertRecord(record, Platform.LONG_ARRAY_OFFSET, recordSize, 0, false);
      if (i % batch == batch - 1) {
        sorter.spill();
      }
    }
    UnsafeSorterIterator iter = sorter.getIterator(0);
    for (int i = 0; i < n; i++) {
      iter.hasNext();
      iter.loadNext();
      assertEquals(i, Platform.getLong(iter.getBaseObject(), iter.getBaseOffset()));
    }
    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testDiskSpilledBytes() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    long[] record = new long[100];
    int recordSize = record.length * 8;
    int n = (int) pageSizeBytes / recordSize * 3;
    for (int i = 0; i < n; i++) {
      record[0] = (long) i;
      sorter.insertRecord(record, Platform.LONG_ARRAY_OFFSET, recordSize, 0, false);
    }
    // We will have at-least 2 memory pages allocated because of rounding happening due to
    // integer division of pageSizeBytes and recordSize.
    assertTrue(sorter.getNumberOfAllocatedPages() >= 2);
    assertEquals(0, taskContext.taskMetrics().diskBytesSpilled());
    assertEquals(0, taskContext.taskMetrics().diskSpillWriteTime());
    UnsafeExternalSorter.SpillableIterator iter =
            (UnsafeExternalSorter.SpillableIterator) sorter.getSortedIterator();
    assertTrue(iter.spill() > 0);
    assertTrue(taskContext.taskMetrics().diskBytesSpilled() > 0);
    long spillWriteTime = taskContext.taskMetrics().diskSpillWriteTime();
    // This spill still has records to write, and the writer flushes on close, so the write
    // time is positive.
    assertTrue(spillWriteTime > 0);
    assertEquals(0, iter.spill());
    assertEquals(spillWriteTime, taskContext.taskMetrics().diskSpillWriteTime());
    // Even if we did not spill second time, the disk spilled bytes should still be non-zero
    assertTrue(taskContext.taskMetrics().diskBytesSpilled() > 0);
    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testPeakMemoryUsed() throws Exception {
    final long recordLengthBytes = 8;
    final long pageSizeBytes = 256;
    final long numRecordsPerPage = pageSizeBytes / recordLengthBytes;
    final UnsafeExternalSorter sorter = UnsafeExternalSorter.create(
      taskMemoryManager,
      blockManager,
      serializerManager,
      taskContext,
      () -> recordComparator,
      prefixComparator,
      1024,
      pageSizeBytes,
      spillElementsThreshold,
      spillSizeThreshold,
      /* spillMergeFactor */ -1,
      shouldUseRadixSort());

    // Peak memory should be monotonically increasing. More specifically, every time
    // we allocate a new page it should increase by exactly the size of the page.
    long previousPeakMemory = sorter.getPeakMemoryUsedBytes();
    long newPeakMemory;
    try {
      for (int i = 0; i < numRecordsPerPage * 10; i++) {
        insertNumber(sorter, i);
        newPeakMemory = sorter.getPeakMemoryUsedBytes();
        if (i % numRecordsPerPage == 0) {
          // We allocated a new page for this record, so peak memory should change
          assertEquals(previousPeakMemory + pageSizeBytes, newPeakMemory);
        } else {
          assertEquals(previousPeakMemory, newPeakMemory);
        }
        previousPeakMemory = newPeakMemory;
      }

      // Spilling should not change peak memory
      sorter.spill();
      newPeakMemory = sorter.getPeakMemoryUsedBytes();
      assertEquals(previousPeakMemory, newPeakMemory);
      for (int i = 0; i < numRecordsPerPage; i++) {
        insertNumber(sorter, i);
      }
      newPeakMemory = sorter.getPeakMemoryUsedBytes();
      assertEquals(previousPeakMemory, newPeakMemory);
    } finally {
      sorter.cleanupResources();
      assertSpillFilesWereCleanedUp();
    }
  }

  @Test
  public void testGetIterator() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    for (int i = 0; i < 100; i++) {
      insertNumber(sorter, i);
    }
    verifyIntIterator(sorter.getIterator(0), 0, 100);
    verifyIntIterator(sorter.getIterator(79), 79, 100);

    sorter.spill();
    for (int i = 100; i < 200; i++) {
      insertNumber(sorter, i);
    }
    sorter.spill();
    verifyIntIterator(sorter.getIterator(79), 79, 200);

    for (int i = 200; i < 300; i++) {
      insertNumber(sorter, i);
    }
    verifyIntIterator(sorter.getIterator(79), 79, 300);
    verifyIntIterator(sorter.getIterator(139), 139, 300);
    verifyIntIterator(sorter.getIterator(279), 279, 300);
    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testGetIteratorOpensOneSpillReaderAtATime() throws Exception {
    final CountingSerializerManager countingSerializerManager = new CountingSerializerManager(
      conf.clone().set(package$.MODULE$.SHUFFLE_SPILL_COMPRESS(), false));
    final UnsafeExternalSorter sorter = UnsafeExternalSorter.create(
      taskMemoryManager,
      blockManager,
      countingSerializerManager,
      taskContext,
      () -> recordComparator,
      prefixComparator,
      /* initialSize */ 1024,
      pageSizeBytes,
      spillElementsThreshold,
      spillSizeThreshold,
      /* spillMergeFactor */ -1,
      shouldUseRadixSort());
    try {
      // Four spill files of 10 records each, then 5 records in memory.
      for (int i = 0; i < 45; i++) {
        insertNumber(sorter, i);
        if (i % 10 == 9) {
          sorter.spill();
        }
      }
      for (int startIndex = 0; startIndex <= 45; startIndex++) {
        countingSerializerManager.reset();
        final UnsafeSorterIterator iter = sorter.getIterator(startIndex);
        verifyIntIterator(iter, startIndex, 45);
        assertFalse(iter.hasNext());
        // Each spill file from the one that holds startIndex is opened once, never two at a time.
        final int filesRead = Math.max(0, 4 - startIndex / 10);
        assertEquals(filesRead, countingSerializerManager.openedStreams);
        assertEquals(Math.min(filesRead, 1), countingSerializerManager.maxOpenStreams);
        assertEquals(0, countingSerializerManager.openStreams);
      }

      // Closing the iterator in the middle closes the open file, and the later files stay unread.
      countingSerializerManager.reset();
      final UnsafeSorterIterator iter = sorter.getIterator(5);
      verifyIntIterator(iter, 5, 15);
      ((Closeable) iter).close();
      assertEquals(2, countingSerializerManager.openedStreams);
      assertEquals(0, countingSerializerManager.openStreams);
    } finally {
      sorter.cleanupResources();
      assertSpillFilesWereCleanedUp();
    }
  }

  @Test
  public void testGetIteratorReleasesClosedSpillReaders() throws Exception {
    // A real task context keeps a completion listener of every spill reader until the task ends.
    TaskContext$.MODULE$.setTaskContext(TaskContext$.MODULE$.empty());
    final UnsafeExternalSorter sorter = newSorter();
    try {
      // Four spill files of 10 records each, and no records in memory.
      for (int i = 0; i < 40; i++) {
        insertNumber(sorter, i);
        if (i % 10 == 9) {
          sorter.spill();
        }
      }
      final UnsafeSorterIterator iter = sorter.getIterator(0);
      final List<WeakReference<Object>> buffers = readAndTrackSpillBuffers(iter, 40, 40);
      assertEquals(4, buffers.size());
      ((Closeable) iter).close();
      // The caller still holds the closed iterator, and the iterator still holds its last spill
      // reader, so only close() dropping the record buffer lets that buffer be freed.
      for (int i = 0; i < 10 && buffers.stream().anyMatch(b -> b.get() != null); i++) {
        System.gc();
        Thread.sleep(10);
      }
      assertEquals(0, buffers.stream().filter(b -> b.get() != null).count(),
        "Closed spill readers that still hold their record buffer");
      Reference.reachabilityFence(iter);
    } finally {
      sorter.cleanupResources();
      TaskContext$.MODULE$.unset();
      assertSpillFilesWereCleanedUp();
    }
  }

  @Test
  public void testGetIteratorReleasesSpillReadersWithoutInMemoryRecords() throws Exception {
    // With no records in memory, the last spill reader is never followed by another part, so the
    // iterator does not close it. Once the caller drops the finished iterator, the completion
    // listener of the task must not keep that reader's record buffer.
    TaskContext$.MODULE$.setTaskContext(TaskContext$.MODULE$.empty());
    final UnsafeExternalSorter sorter = newSorter();
    try {
      // Four spill files of 10 records each, and no records in memory.
      for (int i = 0; i < 40; i++) {
        insertNumber(sorter, i);
        if (i % 10 == 9) {
          sorter.spill();
        }
      }
      final List<WeakReference<Object>> buffers =
        readAndTrackSpillBuffers(sorter.getIterator(0), 40, 40);
      assertEquals(4, buffers.size());
      for (int i = 0; i < 10 && buffers.stream().anyMatch(b -> b.get() != null); i++) {
        System.gc();
        Thread.sleep(10);
      }
      assertEquals(0, buffers.stream().filter(b -> b.get() != null).count(),
        "Spill readers of a dropped iterator that still hold their record buffer");
    } finally {
      sorter.cleanupResources();
      TaskContext$.MODULE$.unset();
      assertSpillFilesWereCleanedUp();
    }
  }

  @Test
  public void testSpillReaderFailsAfterItsTaskCompletes() throws Exception {
    // The task completion listener closes the files of the spill readers. A thread that the task
    // does not wait for can still read after that, and it must fail instead of reading the closed
    // stream.
    final CountingSerializerManager countingSerializerManager = new CountingSerializerManager(
      conf.clone().set(package$.MODULE$.SHUFFLE_SPILL_COMPRESS(), false));
    final UnsafeExternalSorter sorter = newSorter(countingSerializerManager);
    try {
      // Three spill files of 10 records each, and no records in memory.
      for (int i = 0; i < 30; i++) {
        insertNumber(sorter, i);
        if (i % 10 == 9) {
          sorter.spill();
        }
      }
      // After 5 records the task completes in the middle of the first file. After 10 records the
      // next record is in the second file, which the iterator opens after the task completed.
      for (int read : new int[] {5, 10}) {
        final TaskContext task = TaskContext$.MODULE$.empty();
        TaskContext$.MODULE$.setTaskContext(task);
        try {
          countingSerializerManager.reset();
          final UnsafeSorterIterator iter = sorter.getIterator(0);
          verifyIntIterator(iter, 0, read);
          task.markTaskCompleted(Option$.MODULE$.empty());
          final IOException e = assertThrows(IOException.class, () -> {
            assertTrue(iter.hasNext());
            iter.loadNext();
          });
          assertEquals("The spill reader is closed.", e.getMessage());
          assertEquals(0, countingSerializerManager.readsAfterClose);
          ((Closeable) iter).close();
        } finally {
          TaskContext$.MODULE$.unset();
        }
      }
    } finally {
      sorter.cleanupResources();
      assertSpillFilesWereCleanedUp();
    }
  }

  @Test
  public void testGetIteratorFailsAfterClose() throws Exception {
    final CountingSerializerManager countingSerializerManager = new CountingSerializerManager(
      conf.clone().set(package$.MODULE$.SHUFFLE_SPILL_COMPRESS(), false));
    final UnsafeExternalSorter sorter = newSorter(countingSerializerManager);
    try {
      // Three spill files of 10 records each, then 5 records in memory.
      for (int i = 0; i < 35; i++) {
        insertNumber(sorter, i);
        if (i % 10 == 9) {
          sorter.spill();
        }
      }
      // Closed in the middle of the second file, the iteration fails before it returns another
      // record, instead of skipping to the records in memory.
      final UnsafeSorterIterator iter = sorter.getIterator(0);
      verifyIntIterator(iter, 0, 15);
      ((Closeable) iter).close();
      final List<Integer> readAfterClose = new ArrayList<>();
      assertThrows(IOException.class, () -> {
        while (iter.hasNext()) {
          iter.loadNext();
          readAfterClose.add(Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()));
        }
      });
      assertEquals(List.of(), readAfterClose);

      // Closed right after the last record of the first file, the iteration fails when it reaches
      // the second file, and it does not open that file.
      countingSerializerManager.reset();
      final UnsafeSorterIterator iter2 = sorter.getIterator(0);
      verifyIntIterator(iter2, 0, 10);
      ((Closeable) iter2).close();
      assertThrows(IllegalStateException.class, iter2::hasNext);
      assertEquals(1, countingSerializerManager.openedStreams);
    } finally {
      sorter.cleanupResources();
      assertSpillFilesWereCleanedUp();
    }
  }

  @Test
  public void testGetIteratorFailsOnEachReadAfterOpenFails() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    try {
      // Three spill files of 10 records each, then 5 records in memory.
      for (int i = 0; i < 35; i++) {
        insertNumber(sorter, i);
        if (i % 10 == 9) {
          sorter.spill();
        }
      }
      // The second file is cut to one byte, so its reader fails with an IOException when it reads
      // the record count. A deleted file would fail the file length assert of the reader instead.
      Files.write(spillFilesCreated.get(1).toPath(), new byte[] {0});
      final UnsafeSorterIterator iter = sorter.getIterator(0);
      verifyIntIterator(iter, 0, 10);
      // A caller that retries gets the same error, not the records after the second file.
      assertEachReadFails(iter, IOException.class, 3);
      ((Closeable) iter).close();
    } finally {
      sorter.cleanupResources();
      assertSpillFilesWereCleanedUp();
    }
  }

  @Test
  public void testGetIteratorFailsOnEachReadAfterClose() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    try {
      // Three spill files of 10 records each, then 5 records in memory.
      for (int i = 0; i < 35; i++) {
        insertNumber(sorter, i);
        if (i % 10 == 9) {
          sorter.spill();
        }
      }
      // Closed right after the last record of the first file, the iteration fails each time it
      // reaches the second file, instead of skipping the closed files to the records in memory.
      final UnsafeSorterIterator iter = sorter.getIterator(0);
      verifyIntIterator(iter, 0, 10);
      ((Closeable) iter).close();
      assertEachReadFails(iter, IllegalStateException.class, 3);
    } finally {
      sorter.cleanupResources();
      assertSpillFilesWereCleanedUp();
    }
  }

  /**
   * Reads `iter` to its end `reads` times, and checks that each read fails with `expected` before
   * it returns a record.
   */
  private static void assertEachReadFails(
      UnsafeSorterIterator iter, Class<? extends Throwable> expected, int reads) {
    final List<Integer> records = new ArrayList<>();
    for (int i = 1; i <= reads; i++) {
      final int read = i;
      assertThrows(expected, () -> {
        while (iter.hasNext()) {
          iter.loadNext();
          records.add(Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()));
        }
      }, () -> "Read " + read + " returned " + records);
      assertEquals(List.of(), records, "Records returned by read " + read);
    }
  }

  /**
   * Reads all `numRecords` records of `iter` and checks them, also the last record of each spill
   * file, which is read after its reader closed the file. Returns weak references to the record
   * buffers of the first `numSpilledRecords` records.
   */
  private static List<WeakReference<Object>> readAndTrackSpillBuffers(
      UnsafeSorterIterator iter, int numRecords, int numSpilledRecords) throws IOException {
    final List<WeakReference<Object>> buffers = new ArrayList<>();
    Object lastBuffer = null;
    for (int i = 0; i < numRecords; i++) {
      assertTrue(iter.hasNext());
      iter.loadNext();
      assertNotNull(iter.getBaseObject());
      assertEquals(i, Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()));
      if (i < numSpilledRecords && iter.getBaseObject() != lastBuffer) {
        lastBuffer = iter.getBaseObject();
        buffers.add(new WeakReference<>(lastBuffer));
      }
    }
    assertFalse(iter.hasNext());
    return buffers;
  }

  /**
   * A SerializerManager that counts the spill file streams that it wraps for reading and that are
   * not closed yet. It reads and writes like the suite's serializerManager.
   */
  private static final class CountingSerializerManager extends SerializerManager {
    int openStreams = 0;
    int maxOpenStreams = 0;
    int openedStreams = 0;
    // Reads of a stream after its close. Such a read fails without reaching the file.
    int readsAfterClose = 0;

    CountingSerializerManager(SparkConf conf) {
      super(new JavaSerializer(conf), conf);
    }

    void reset() {
      openedStreams = 0;
      maxOpenStreams = openStreams;
      readsAfterClose = 0;
    }

    @Override
    public InputStream wrapStream(BlockId blockId, InputStream s) {
      openedStreams++;
      openStreams++;
      maxOpenStreams = Math.max(maxOpenStreams, openStreams);
      return new FilterInputStream(super.wrapStream(blockId, s)) {
        private boolean closed = false;

        @Override
        public int read() throws IOException {
          checkOpen();
          return super.read();
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
          checkOpen();
          return super.read(b, off, len);
        }

        private void checkOpen() throws IOException {
          if (closed) {
            readsAfterClose++;
            throw new IOException("Read after close");
          }
        }

        @Override
        public void close() throws IOException {
          if (!closed) {
            closed = true;
            openStreams--;
          }
          super.close();
        }
      };
    }
  }

  @Test
  public void testGetIteratorWithMoreThanIntMaxSpilledRecords() throws Exception {
    // Writing more than Integer.MAX_VALUE records is infeasible in a unit test, so simulate two
    // spill files whose record counts add up past it. With an `int` running count the total
    // wrapped negative: the second spill file was skipped and the in-memory tail was asked to
    // skip ~2^31 records, throwing ArrayIndexOutOfBoundsException.
    final UnsafeExternalSorter sorter = newSorter();
    try {
      final UnsafeSorterSpillWriter largeSpill = mockSpillWriter(Integer.MAX_VALUE);
      final UnsafeSorterSpillWriter smallSpill = mockSpillWriter(10);
      sorter.addSpillWriterForTesting(largeSpill);
      sorter.addSpillWriterForTesting(smallSpill);
      for (int i = 0; i < 5; i++) {
        insertNumber(sorter, i);
      }

      final UnsafeSorterIterator iter = sorter.getIterator(0);
      verify(largeSpill).getReader(any());
      // The second spill file is opened only when the iteration reaches it.
      verify(smallSpill, never()).getReader(any());
      assertEquals((long) Integer.MAX_VALUE + 10 + 5, iter.getNumRecords());
      // The mocked spill readers are empty, so the iterator reaches the in-memory tail, which
      // must start at its first record rather than be advanced.
      verifyIntIterator(iter, 0, 5);
      assertFalse(iter.hasNext());
      verify(smallSpill).getReader(any());
    } finally {
      sorter.cleanupResources();
      assertSpillFilesWereCleanedUp();
    }
  }

  /** A spill writer that reports `numRecords` spilled records and returns an empty reader. */
  private static UnsafeSorterSpillWriter mockSpillWriter(int numRecords) throws IOException {
    final UnsafeSorterSpillReader reader = mock(UnsafeSorterSpillReader.class);
    when(reader.getNumRecords()).thenReturn((long) numRecords);
    final UnsafeSorterSpillWriter writer = mock(UnsafeSorterSpillWriter.class);
    when(writer.recordsSpilled()).thenReturn(numRecords);
    when(writer.getReader(any())).thenReturn(reader);
    return writer;
  }

  @Test
  public void testNoOOMDuringSpill() throws Exception {
    final UnsafeExternalSorter sorter = newSorter();
    for (int i = 0; i < 100; i++) {
      insertNumber(sorter, i);
    }

    // Check that spilling still succeeds when the task is starved for memory.
    memoryManager.markConsequentOOM(Integer.MAX_VALUE);
    sorter.spill();
    memoryManager.resetConsequentOOM();

    // Ensure that records can be appended after spilling, i.e. check that the sorter will allocate
    // the new pointer array that it could not allocate while spilling.
    for (int i = 0; i < 100; ++i) {
      insertNumber(sorter, i);
    }

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }


  @Test
  public void testGetNumRecordsCountsUnspilledRecords() throws Exception {
    // The merged iterator must count every record it will produce, including the ones still held
    // in memory, which reach the merger as a SpillableIterator.
    final UnsafeExternalSorter sorter = newSorter();
    try {
      for (int i = 0; i < 5; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
      for (int i = 5; i < 10; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
      for (int i = 10; i < 15; i++) {
        insertNumber(sorter, i);
      }
      // Pin the branch under test: two spills plus records left in memory, so getSortedIterator()
      // merges spill readers with a SpillableIterator rather than taking a single-source path.
      assertEquals(2, spillFilesCreated.size());

      UnsafeSorterIterator iter = sorter.getSortedIterator();
      assertEquals(15, iter.getNumRecords());

      int consumed = 0;
      while (iter.hasNext()) {
        iter.loadNext();
        consumed++;
      }
      assertEquals(15, consumed);
    } finally {
      sorter.cleanupResources();
    }
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testGetNumRecordsIsATotalNotARemainingCount() throws Exception {
    // getNumRecords() is a fixed total for every UnsafeSorterIterator, so it must not change as
    // the iterator is consumed. This pins the no-spill branch of getSortedIterator(), which
    // returns a SpillableIterator directly, against the merged branch above.
    final UnsafeExternalSorter sorter = newSorter();
    try {
      for (int i = 0; i < 15; i++) {
        insertNumber(sorter, i);
      }
      assertEquals(0, spillFilesCreated.size());

      UnsafeSorterIterator iter = sorter.getSortedIterator();
      assertEquals(15, iter.getNumRecords());

      int consumed = 0;
      while (iter.hasNext()) {
        iter.loadNext();
        consumed++;
      }
      assertEquals(15, consumed);
      assertEquals(15, iter.getNumRecords(), "getNumRecords() must not count down");
    } finally {
      sorter.cleanupResources();
    }
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testGetNumRecordsWithoutUnspilledRecords() throws Exception {
    // The all-spilled case has always been counted correctly; this pins it so the changes above
    // cannot regress it.
    final UnsafeExternalSorter sorter = newSorter();
    try {
      for (int i = 0; i < 5; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
      for (int i = 5; i < 10; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
      assertEquals(2, spillFilesCreated.size());

      UnsafeSorterIterator iter = sorter.getSortedIterator();
      assertEquals(10, iter.getNumRecords());

      int consumed = 0;
      while (iter.hasNext()) {
        iter.loadNext();
        consumed++;
      }
      assertEquals(10, consumed);
    } finally {
      sorter.cleanupResources();
    }
    assertSpillFilesWereCleanedUp();
  }

  private void verifyIntIterator(UnsafeSorterIterator iter, int start, int end)
      throws IOException {
    for (int i = start; i < end; i++) {
      assertTrue(iter.hasNext());
      iter.loadNext();
      assertEquals(Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()), i);
    }
  }

  @Test
  public void testBoundedMergeWithSmallMergeFactor() throws Exception {
    // Set merge factor to 3 so bounded merge is triggered with just a few spills
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(3);

    // Insert records and spill multiple times to create 6 spill files
    for (int spill = 0; spill < 6; spill++) {
      for (int i = spill * 10; i < (spill + 1) * 10; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
    }

    // Verify bounded merge was triggered with 1 intermediate round
    // 6 spills, factor 3: round 1 merges [3,3] → 2 files, then final merge
    UnsafeSorterIterator iter = sorter.getSortedIterator();
    assertEquals(1, sorter.getSpillMergeRounds());
    verifyIntIterator(iter, 0, 60);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeDisabled() throws Exception {
    // Set merge factor to -1 to disable bounded merge (legacy behavior)
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(-1);

    for (int spill = 0; spill < 5; spill++) {
      for (int i = spill * 5; i < (spill + 1) * 5; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
    }

    UnsafeSorterIterator iter = sorter.getSortedIterator();
    assertEquals(0, sorter.getSpillMergeRounds());
    verifyIntIterator(iter, 0, 25);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testSingleRoundLoserTreeMergeWithInMemoryRecords() throws Exception {
    // More spills than LINEAR_MERGE_MAX_RUNS, merged in a single round (merge factor -1) together
    // with the records still in memory, so the loser tree runs over real UnsafeSorterSpillReaders
    // and the SpillableIterator. Run r holds r, r + numRuns, r + 2 * numRuns, ..., so the runs
    // interleave and the winner changes on every record.
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(-1);
    final int numSpills = UnsafeSorterSpillMerger.LINEAR_MERGE_MAX_RUNS + 1;
    final int numRuns = numSpills + 1;
    final int recordsPerRun = 10;

    for (int run = 0; run < numRuns; run++) {
      for (int i = 0; i < recordsPerRun; i++) {
        insertNumber(sorter, i * numRuns + run);
      }
      if (run < numSpills) {
        sorter.spill();
      }
    }
    assertEquals(numSpills, spillFilesCreated.size());

    UnsafeSorterIterator iter = sorter.getSortedIterator();
    assertEquals(0, sorter.getSpillMergeRounds()); // single round: the loser-tree path
    verifyIntIterator(iter, 0, numRuns * recordsPerRun);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeWithLoserTreeFactor() throws Exception {
    // Merge factor above LINEAR_MERGE_MAX_RUNS with enough spills to trigger an intermediate
    // bounded round plus a final merge with in-memory records, exercising LoserTreeMerger inside
    // UnsafeSorterBoundedSpillMerger.
    final UnsafeExternalSorter sorter = newSorter();
    final int mergeFactor = UnsafeSorterSpillMerger.LINEAR_MERGE_MAX_RUNS + 1;
    sorter.setSpillMergeFactor(mergeFactor);
    final int numSpills = mergeFactor + 2;
    final int numRuns = numSpills + 1;
    final int recordsPerRun = 10;

    for (int run = 0; run < numRuns; run++) {
      for (int i = 0; i < recordsPerRun; i++) {
        insertNumber(sorter, i * numRuns + run);
      }
      if (run < numSpills) {
        sorter.spill();
      }
    }
    assertEquals(numSpills, spillFilesCreated.size());

    UnsafeSorterIterator iter = sorter.getSortedIterator();
    assertEquals(1, sorter.getSpillMergeRounds());
    verifyIntIterator(iter, 0, numRuns * recordsPerRun);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeWithInMemoryData() throws Exception {
    // Set merge factor to 2 to force multi-round merge
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(2);

    // Create 4 spill files
    for (int spill = 0; spill < 4; spill++) {
      for (int i = spill * 5; i < (spill + 1) * 5; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
    }
    // Leave some data in memory (not spilled)
    insertNumber(sorter, 20);
    insertNumber(sorter, 21);
    insertNumber(sorter, 22);

    // 4 spills, factor 2: round 1 merges [2,2] → 2 files, then final merge
    UnsafeSorterIterator iter = sorter.getSortedIterator();
    assertEquals(1, sorter.getSpillMergeRounds());
    verifyIntIterator(iter, 0, 23);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeMergeFactor2StressTest() throws Exception {
    // Merge factor 2 is the worst case — maximizes number of intermediate rounds
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(2);

    int numSpills = 8;
    int recordsPerSpill = 10;
    int totalRecords = numSpills * recordsPerSpill;

    for (int spill = 0; spill < numSpills; spill++) {
      for (int i = spill * recordsPerSpill; i < (spill + 1) * recordsPerSpill; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
    }

    // 8 spills, factor 2: round 1 [2,2,2,2]→4, round 2 [2,2]→2, then final
    UnsafeSorterIterator iter = sorter.getSortedIterator();
    assertEquals(2, sorter.getSpillMergeRounds());
    verifyIntIterator(iter, 0, totalRecords);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeOddSpillCountWithCarryForward() throws Exception {
    // 7 spills with factor 2: exercises carry-forward of original file across rounds.
    // Round 1: [S1,S2]->T1, [S3,S4]->T2, [S5,S6]->T3, [S7]->carry
    // Round 2: [T1,T2]->T4, [T3,S7]->T5 (S7 is original, must not be deleted by merger)
    // Final:   [T4,T5] -> sorted
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(2);

    int numSpills = 7;
    int recordsPerSpill = 8;
    int totalRecords = numSpills * recordsPerSpill;

    for (int spill = 0; spill < numSpills; spill++) {
      for (int i = spill * recordsPerSpill; i < (spill + 1) * recordsPerSpill; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
    }

    UnsafeSorterIterator iter = sorter.getSortedIterator();
    verifyIntIterator(iter, 0, totalRecords);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeSpillCountExactlyEqualsFactor() throws Exception {
    // When spill count == merge factor, should use single-round path (not bounded merge)
    // because the condition is spillWriters.size() > spillMergeFactor
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(5);

    for (int spill = 0; spill < 5; spill++) {
      for (int i = spill * 6; i < (spill + 1) * 6; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
    }

    // 5 spills == factor 5: single-round merge, no bounded merge triggered
    UnsafeSorterIterator iter = sorter.getSortedIterator();
    assertEquals(0, sorter.getSpillMergeRounds());
    verifyIntIterator(iter, 0, 30);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeMultipleIntermediateRounds() throws Exception {
    // 20 spills with factor 3: exercises multiple intermediate rounds.
    // Round 1: 20 -> 7 (6 groups of 3 + 1 group of 2)
    // Round 2: 7 -> 3 (2 groups of 3 + 1 group of 1)
    // Final:   3 -> sorted
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(3);

    int numSpills = 20;
    int recordsPerSpill = 5;
    int totalRecords = numSpills * recordsPerSpill;

    for (int spill = 0; spill < numSpills; spill++) {
      for (int i = spill * recordsPerSpill; i < (spill + 1) * recordsPerSpill; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
    }

    // 20 spills, factor 3: round 1 → 7 files, round 2 → 3 files, then final
    UnsafeSorterIterator iter = sorter.getSortedIterator();
    assertEquals(2, sorter.getSpillMergeRounds());
    verifyIntIterator(iter, 0, totalRecords);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeSingleSpillWithBoundedMergeEnabled() throws Exception {
    // Single spill file with bounded merge enabled — should use single-round path
    // since 1 > 2 is false.
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(2);

    for (int i = 0; i < 10; i++) {
      insertNumber(sorter, i);
    }
    sorter.spill();

    UnsafeSorterIterator iter = sorter.getSortedIterator();
    verifyIntIterator(iter, 0, 10);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeWithInterleavedData() throws Exception {
    // Each spill has data that interleaves with other spills' data.
    // This verifies that intermediate merge actually sorts (not just concatenates).
    // Spill 0: [0, 4, 8, 12, 16]  Spill 1: [1, 5, 9, 13, 17]
    // Spill 2: [2, 6, 10, 14, 18] Spill 3: [3, 7, 11, 15, 19]
    // With factor 2:
    //   Round 1: merge(S0,S1)->[0,1,4,5,8,9,12,13,16,17], merge(S2,S3)->[2,3,6,7,...]
    //   Final:   merge both -> [0,1,2,...,19]
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(2);

    int numSpills = 4;
    int recordsPerSpill = 5;
    for (int spill = 0; spill < numSpills; spill++) {
      for (int j = 0; j < recordsPerSpill; j++) {
        insertNumber(sorter, spill + j * numSpills);
      }
      sorter.spill();
    }

    int totalRecords = numSpills * recordsPerSpill;
    UnsafeSorterIterator iter = sorter.getSortedIterator();
    verifyIntIterator(iter, 0, totalRecords);
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeSnapshotIsolatedFromConcurrentSpill() throws Exception {
    // Verifies the prepareBoundedMerge() seam contract: ctx.snapshot is a defensive
    // copy frozen at prepare-time, isolated from any later mutation of the live
    // spillWriters list. The test drives the worst-case scenario by direct sequencing:
    // an external-trigger spill() (the route a sibling MemoryConsumer takes under
    // memory pressure) appends a writer to live spillWriters AND rebinds
    // readingIterator.upstream to read it -- the merger must consume that file exactly
    // once via readingIterator, not twice via the snapshot.
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(2);

    final int numSpills = 4;
    final int recordsPerSpill = 8;
    final int totalSpilled = numSpills * recordsPerSpill;
    final int inMemRecords = 5;
    final int totalRecords = totalSpilled + inMemRecords;

    // Build numSpills spills with disjoint, interleaved keys.
    for (int spill = 0; spill < numSpills; spill++) {
      for (int j = 0; j < recordsPerSpill; j++) {
        insertNumber(sorter, spill + j * numSpills);
      }
      sorter.spill();
    }
    // Leave a few records in memory so readingIterator has unread data that a
    // concurrent spill() can drain into a new spill file.
    for (int j = 0; j < inMemRecords; j++) {
      insertNumber(sorter, totalSpilled + j);
    }

    // Phase 1: snapshot + publish readingIterator (production order).
    UnsafeExternalSorter.BoundedMergerContext ctx = sorter.prepareBoundedMerge();
    assertNotNull(ctx.inMemIter,
        "readingIterator should be published when inMemSorter has data");
    final int snapshotSizeBefore = ctx.snapshot.size();
    final int spillFilesBefore = spillFilesCreated.size();

    // Phase 2: external-trigger spill. Routes through readingIterator.spill():
    // appends a writer to the live spillWriters AND rebinds readingIterator.upstream.
    final MemoryConsumer externalTrigger =
        new MemoryConsumer(taskMemoryManager, MemoryMode.ON_HEAP) {
          @Override
          public long spill(long size, MemoryConsumer trigger) {
            return 0;
          }
        };
    long bytesSpilled = sorter.spill(Long.MAX_VALUE, externalTrigger);
    assertTrue(bytesSpilled > 0L,
        "external-trigger spill must fire to exercise the seam contract");
    // Exactly one new spill file should have been produced by the external-trigger spill.
    assertEquals(spillFilesBefore + 1, spillFilesCreated.size(),
        "external-trigger spill should produce exactly one new spill file");
    // Defensive-copy invariant: the post-spill snapshot is unchanged. A future
    // refactor that aliases ctx.snapshot to the live spillWriters field instead of
    // copying it would fail this assertion.
    assertEquals(snapshotSizeBefore, ctx.snapshot.size(),
        "ctx.snapshot must be isolated from live spillWriters mutation");

    // Phase 3: merge using the frozen snapshot.
    UnsafeSorterIterator iter = ctx.merger.merge(ctx.snapshot, ctx.inMemIter);

    // Each input record must appear exactly once: no duplicates, no losses.
    BitSet seen = new BitSet(totalRecords);
    int count = 0;
    while (iter.hasNext()) {
      iter.loadNext();
      int v = Platform.getInt(iter.getBaseObject(), iter.getBaseOffset());
      assertTrue(v >= 0 && v < totalRecords, "record out of range: " + v);
      assertFalse(seen.get(v), "duplicate record observed: " + v);
      seen.set(v);
      count++;
    }
    assertEquals(totalRecords, count, "wrong record count");
    assertEquals(totalRecords, seen.cardinality(), "missing records");

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }

  @Test
  public void testBoundedMergeWithDuplicateKeys() throws Exception {
    // Multiple spills contain identical keys. Verifies that all duplicates are
    // preserved through intermediate merge rounds and the full comparator chain
    // (prefix + record) works correctly.
    final UnsafeExternalSorter sorter = newSorter();
    sorter.setSpillMergeFactor(2);

    int numSpills = 4;
    int valuesPerSpill = 5;
    for (int spill = 0; spill < numSpills; spill++) {
      for (int i = 0; i < valuesPerSpill; i++) {
        insertNumber(sorter, i);
      }
      sorter.spill();
    }

    // All 20 records should come back, sorted with duplicates adjacent:
    // [0,0,0,0, 1,1,1,1, 2,2,2,2, 3,3,3,3, 4,4,4,4]
    int totalRecords = numSpills * valuesPerSpill;
    UnsafeSorterIterator iter = sorter.getSortedIterator();
    for (int i = 0; i < totalRecords; i++) {
      assertTrue(iter.hasNext());
      iter.loadNext();
      int expectedValue = i / numSpills;
      assertEquals(expectedValue, iter.getKeyPrefix());
      assertEquals(expectedValue,
          Platform.getInt(iter.getBaseObject(), iter.getBaseOffset()));
    }
    assertFalse(iter.hasNext());

    sorter.cleanupResources();
    assertSpillFilesWereCleanedUp();
  }
}
