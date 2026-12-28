// Copied from stream-lib v2.9.8 (https://github.com/addthis/stream-lib)
//   src/test/java/com/clearspring/analytics/stream/cardinality/TestICardinality.java
// Changed: the package prefix; only the streamElement helper is kept.

/*
 * Copyright (C) 2011 Clearspring Technologies, Inc. 
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.util.collection.streamlib.stream.cardinality;

import java.util.Random;

public class TestICardinality {

    private static Random prng = new Random();

    public static Object streamElement(int i) {
        return Long.toHexString(prng.nextLong());
        //return se++;
    }
}
