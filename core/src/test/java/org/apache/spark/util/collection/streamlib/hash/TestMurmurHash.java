// Copied from stream-lib v2.9.8 (https://github.com/addthis/stream-lib)
//   src/test/java/com/clearspring/analytics/hash/TestMurmurHash.java
// Changed: the package prefix, and JUnit 4 to JUnit 5.

package org.apache.spark.util.collection.streamlib.hash;
/**
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * @author epollan
 */
public class TestMurmurHash {

    @Test
    public void testHashByteArrayOverload() {
        String input = "hashthis";
        byte[] inputBytes = input.getBytes();

        int hashOfString = MurmurHash.hash(input);
        assertEquals(hashOfString, MurmurHash.hash(inputBytes), "MurmurHash.hash(byte[]) did not match MurmurHash.hash(String)");

        Object bytesAsObject = inputBytes;
        assertEquals(hashOfString, MurmurHash.hash(bytesAsObject), "MurmurHash.hash(Object) given a byte[] did not match MurmurHash.hash(String)");
    }

    @Test
    public void testHash64ByteArrayOverload() {
        String input = "hashthis";
        byte[] inputBytes = input.getBytes();

        long hashOfString = MurmurHash.hash64(input);
        assertEquals(hashOfString, MurmurHash.hash64(inputBytes), "MurmurHash.hash64(byte[]) did not match MurmurHash.hash64(String)");

        Object bytesAsObject = inputBytes;
        assertEquals(hashOfString, MurmurHash.hash64(bytesAsObject), "MurmurHash.hash64(Object) given a byte[] did not match MurmurHash.hash64(String)");
    }

    // test the returned valued of hash functions against the reference implementation: https://github.com/aappleby/smhasher.git

    @Test
    public void testHash64() throws Exception {
        final long actualHash = MurmurHash.hash64("hashthis");
        final long expectedHash = -8896273065425798843L;

        assertEquals(expectedHash, actualHash, "MurmurHash.hash64(String) returns wrong hash value");
    }

    @Test
    public void testHash() throws Exception {
        final long actualHash = MurmurHash.hash("hashthis");
        final long expectedHash = -1974946086L;

        assertEquals(expectedHash, actualHash, "MurmurHash.hash(String) returns wrong hash value");
    }
}