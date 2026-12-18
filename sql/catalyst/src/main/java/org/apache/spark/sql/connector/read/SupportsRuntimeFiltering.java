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

import org.apache.spark.annotation.Experimental;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.sources.Filter;
import org.apache.spark.sql.internal.connector.PredicateUtils;

/**
 * A mix-in interface for {@link Scan}. Data sources can implement this interface if they can
 * filter initially planned {@link InputPartition}s using predicates Spark infers at runtime.
 * <p>
 * Note that Spark will push runtime filters only if they are beneficial.
 *
 * @since 3.2.0
 */
@Experimental
public interface SupportsRuntimeFiltering extends SupportsRuntimeV2Filtering {
  /**
   * Returns attributes this scan can be filtered by at runtime.
   * <p>
   * Spark will call {@link #filter(Filter[])} if it can derive a runtime
   * predicate for any of the filter attributes.
   * <p>
   * Each reference must resolve against the scan relation output when Spark builds it. Attributes
   * pruned out of {@link Scan#readSchema()} fail to resolve.
   */
  NamedReference[] filterAttributes();

  /**
   * Filters this scan using runtime filters.
   * <p>
   * The provided expressions must be interpreted as a set of filters that are ANDed together.
   * Implementations may use the filters to prune initially planned {@link InputPartition}s.
   * <p>
   * When adapting a runtime {@code IN} predicate, Spark passes {@code CHAR} and {@code VARCHAR}
   * values without padding or trimming them to the declared length. It omits the filter if its
   * key contains a bounded string and requires a non-binary collation.
   * <p>
   * Spark currently tracks runtime-filter eligibility by root attribute. If
   * {@link #filterAttributes()}
   * returns a nested reference, this method may receive a filter on another nested field under
   * the same root. Implementations must inspect each filter and use only filters they can apply.
   * Nested paths are encoded in a V1 {@link Filter} as dot-separated names, with each path part
   * quoted as needed, such as {@code parent.`child.with.dot`}. A top-level column whose name
   * contains a dot remains quoted, such as {@code `parent.child`}.
   * <p>
   * If the scan also implements {@link SupportsReportPartitioning}, it must preserve
   * the originally reported partitioning during runtime filtering. While applying runtime filters,
   * the scan may detect that some {@link InputPartition}s have no matching data, in which case
   * it can either replace the initially planned {@link InputPartition}s that have no matching data
   * with empty {@link InputPartition}s, or report only a subset of the original partition values
   * (omitting those with no data) via {@link Batch#planInputPartitions()}. The scan must not report
   * new partition values that were not present in the original partitioning.
   * <p>
   * Note that Spark will call {@link Scan#toBatch()} again after filtering the scan at runtime.
   *
   * @param filters data source filters used to filter the scan at runtime
   */
  void filter(Filter[] filters);

  default void filter(Predicate[] predicates) {
    this.filter(PredicateUtils.toV1RuntimeFilters(predicates));
  }
}
