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

package org.apache.spark.sql.catalyst.analysis

import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Key for the per-query relation cache in [[AnalysisContext]], shared by [[RelationResolution]].
 *
 * The complete option map is part of the key because the resolved relation carries it into scan
 * and write planning. References may reuse the same `Table` when their table-state options match,
 * but references with different options must not reuse the same cached relation.
 *
 * `charVarcharFirstClassTypes` is set for a key of the relation cache: a persisted view body is
 * analyzed with the configs saved with the view, and its relations must type CHAR/VARCHAR as those
 * configs do, not as the caller that cached them. The v2 view cache leaves it unset, as its entry
 * types the view for each setting, and so does the relation cache for a v2 view without
 * CHAR/VARCHAR columns, whose plan does not depend on the setting.
 */
private[sql] case class RelationCacheKey(
    nameParts: Seq[String],
    timeTravelSpec: Option[TimeTravelSpec],
    options: CaseInsensitiveStringMap,
    charVarcharFirstClassTypes: Option[Boolean] = None)
