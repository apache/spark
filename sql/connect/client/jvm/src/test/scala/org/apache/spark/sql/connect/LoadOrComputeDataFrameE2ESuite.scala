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
package org.apache.spark.sql.connect

import java.io.File

import org.apache.spark.sql.connect.test.{ConnectFunSuite, RemoteSparkSession, SQLHelper}

class LoadOrComputeDataFrameE2ESuite
    extends ConnectFunSuite
    with RemoteSparkSession
    with SQLHelper {

  private def ids(df: org.apache.spark.sql.DataFrame): Seq[Long] =
    df.collect().map(_.getLong(0)).toSeq.sorted

  test("SPARK-62068: computes and stores the dataset on the first call") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      assert(
        ids(spark.loadOrComputeDataFrame(path, () => spark.range(3).toDF())) === Seq(0, 1, 2))
      assert(new File(dir, "_spark_load_or_compute_success").exists())
    }
  }

  test("SPARK-62068: loads existing dataset instead of recomputing") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      var calls = 0
      def compute(): DataFrame = {
        calls += 1
        spark.range(3).toDF()
      }

      assert(ids(spark.loadOrComputeDataFrame(path, () => compute())) === Seq(0, 1, 2))
      assert(ids(spark.loadOrComputeDataFrame(path, () => compute())) === Seq(0, 1, 2))
      assert(calls === 1)
    }
  }
}
