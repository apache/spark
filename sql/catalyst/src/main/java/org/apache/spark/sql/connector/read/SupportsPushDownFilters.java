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
import org.apache.spark.sql.sources.Filter;

/**
 * A mix-in interface for {@link ScanBuilder}. Data sources can implement this interface to
 * push down filters to the data source and reduce the size of the data to be read.
 *
 * @since 3.0.0
 */
@Evolving
public interface SupportsPushDownFilters extends ScanBuilder {

  /**
   * Pushes down filters, and returns filters that need to be evaluated after scanning.
   * <p>
   * Rows should be returned from the data source if and only if all of the filters match. That is,
   * filters must be interpreted as ANDed together.
   * <p>
   * Spark takes a filter that is neither one of the returned filters nor a conjunct of one of
   * them as fully evaluated by the data source, and may leave it out of the filters that it
   * evaluates after a batch scan. So the data source and the returned filters together must
   * enforce every filter that was passed in, also when a filter is returned in a form other
   * than the one it was passed in.
   * <p>
   * The scans of streaming queries get the filters too, since 4.4.0, if the table returns
   * {@link org.apache.spark.sql.connector.catalog.TableCapability#STREAMING_FILTER_PUSHDOWN} and
   * {@code spark.sql.streaming.v2FilterPushdown.enabled} is true. Spark evaluates all of them
   * after a streaming scan, also those that this does not return.
   */
  Filter[] pushFilters(Filter[] filters);

  /**
   * Returns the filters that are pushed to the data source via {@link #pushFilters(Filter[])}.
   * <p>
   * There are 3 kinds of filters:
   * <ol>
   *  <li>pushable filters which don't need to be evaluated again after scanning.</li>
   *  <li>pushable filters which still need to be evaluated after scanning, e.g. parquet row
   *  group filter.</li>
   *  <li>non-pushable filters.</li>
   * </ol>
   * <p>
   * Both case 1 and 2 should be considered as pushed filters and should be returned by this method.
   * <p>
   * It's possible that there is no filters in the query and {@link #pushFilters(Filter[])}
   * is never called, empty array should be returned for this case.
   */
  Filter[] pushedFilters();
}
