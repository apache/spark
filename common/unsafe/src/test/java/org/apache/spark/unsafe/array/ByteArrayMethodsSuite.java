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

package org.apache.spark.unsafe.array;

import java.nio.charset.StandardCharsets;

import org.apache.spark.unsafe.Platform;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class ByteArrayMethodsSuite {

  private static final long OFFSET = Platform.BYTE_ARRAY_OFFSET;

  @Test
  public void indexOfTargetLengthBuckets() {
    String pattern = "abcdefghijklmnopqrst";
    for (int len = 1; len <= pattern.length(); len++) {
      byte[] source = ("xyz" + pattern.substring(0, len)).getBytes(StandardCharsets.UTF_8);
      byte[] target = pattern.substring(0, len).getBytes(StandardCharsets.UTF_8);
      assertEquals(3, ByteArrayMethods.indexOf(
          source, OFFSET, source.length, target, OFFSET, target.length, 0));
      assertEquals(-1, ByteArrayMethods.indexOf(
          source, OFFSET, source.length, target, OFFSET, target.length, 4));
    }
  }


}
