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

package org.apache.spark.sql.connector.read;

import org.apache.spark.annotation.Evolving;

/**
 * A physical representation of a data source scan for batch queries. This interface is used to
 * provide physical information, like how many partitions the scanned data has, and how to read
 * records from the partitions.
 * <p>
 * Spark compares batches with {@code equals} to find the parts of a query that read the same
 * data, see {@link Scan}. Two batches may therefore compare equal only when they return the same
 * rows. This includes the effect of the filters and of the other operations that were pushed to
 * the {@link ScanBuilder} of each batch's scan. {@code hashCode} must agree with {@code equals}.
 * An implementation that keeps the identity comparison of {@link Object} follows the rule.
 * <p>
 * The rule does not cover runtime filters, which Spark compares itself. A batch does not have to
 * change what it is equal to when Spark pushes runtime filters to its {@link Scan} after the scan
 * returned the batch, see {@link SupportsRuntimeV2Filtering}.
 *
 * @since 3.0.0
 */
@Evolving
public interface Batch {

  /**
   * Returns a list of {@link InputPartition input partitions}. Each {@link InputPartition}
   * represents a data split that can be processed by one Spark task. The number of input
   * partitions returned here is the same as the number of RDD partitions this scan outputs.
   * <p>
   * If the {@link Scan} supports filter pushdown, this Batch is likely configured with a filter
   * and is responsible for creating splits for that filter, which is not a full scan.
   * <p>
   * Spark may call this method more than once for the same scan, for instance when it plans the
   * scan again for runtime filtering. A data source whose planning is costly can cache the
   * partitions in its {@link Scan}, and plan them again once runtime filtering narrows the scan.
   */
  InputPartition[] planInputPartitions();

  /**
   * Returns a factory to create a {@link PartitionReader} for each {@link InputPartition}.
   */
  PartitionReaderFactory createReaderFactory();
}
