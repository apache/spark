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

package org.apache.spark.sql.types;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.junit.jupiter.api.Test;

import org.apache.spark.SparkThrowable;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests of the I/O methods of {@link FileRef} in a JVM without the storage of Spark SQL, as in a
 * Spark Connect client. The storage itself is tested in sql/catalyst and sql/core.
 */
class FileRefClientSuite {

  private final byte[] bytes = "hello".getBytes(StandardCharsets.UTF_8);

  private static byte[] readAll(FileRef file) throws IOException {
    try (InputStream in = file.open()) {
      return in.readAllBytes();
    }
  }

  @Test
  void openReturnsTheInlineBytesWithoutStorage() throws IOException {
    FileRef inline = new FileRef(null, null, null, null, null, bytes);
    assertArrayEquals(bytes, readAll(inline));
    // The inline bytes come first, also when the value has a uri and a range.
    FileRef both = new FileRef("file:///does/not/exist", 1L, 2L, null, null, bytes);
    assertArrayEquals(bytes, readAll(both));
    FileRef empty = new FileRef("file:///does/not/exist", null, null, null, null, new byte[0]);
    assertArrayEquals(new byte[0], readAll(empty));
  }

  private static void assertStorageUnavailable(String method, Runnable call) {
    RuntimeException e = assertThrows(RuntimeException.class, call::run);
    SparkThrowable error = assertInstanceOf(SparkThrowable.class, e);
    assertEquals("FILE_TYPE_STORAGE_UNAVAILABLE", error.getCondition());
    assertEquals("0A000", error.getSqlState());
    assertEquals(Map.of("method", "FileRef." + method), error.getMessageParameters());
  }

  @Test
  void methodsThatNeedStorageFailWithoutIt() {
    FileRef external = new FileRef("file:///tmp/a.txt", null, null, null, null);
    FileRef inline = new FileRef(null, null, null, null, null, bytes);
    assertStorageUnavailable("open", external::open);
    assertStorageUnavailable("asLocalFile", external::asLocalFile);
    assertStorageUnavailable("asLocalFile", inline::asLocalFile);
    assertStorageUnavailable("fromBytes", () -> FileRef.fromBytes(bytes, "file:///tmp/b.txt"));
    assertStorageUnavailable(
        "fromBytes", () -> FileRef.fromBytes(bytes, "file:///tmp/b.txt", "text/plain"));
    File local = new File("a.txt");
    assertStorageUnavailable(
        "fromLocalFile", () -> FileRef.fromLocalFile(local, "file:///tmp/b.txt"));
    assertStorageUnavailable(
        "fromLocalFile", () -> FileRef.fromLocalFile(local, "file:///tmp/b.txt", "text/plain"));
  }

  @Test
  void constructorsRejectNullContent() {
    assertThrows(NullPointerException.class, () -> FileRef.fromBytes(null, "file:///tmp/b"));
    assertThrows(NullPointerException.class, () -> FileRef.fromLocalFile(null, "file:///tmp/b"));
  }
}
