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

package org.apache.spark.sql.catalyst.analysis.resolver

import org.apache.spark.sql.catalyst.analysis.TimeTravelSpec
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * The [[RelationId]] is a unique identifier for a relation. It is used to lookup the relations
 * which were processed by the [[MetadataResolver]] to substitute the unresolved relations in single
 * pass during the analysis phase.
 */
case class RelationId(
    multipartIdentifier: Seq[String],
    options: CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty,
    isStreaming: Boolean = false,
    timeTravelSpec: Option[TimeTravelSpec] = None,
    // The reference's identifier as written, set only where caller-supplied relations apply. A
    // view body is resolved with them cleared, so it does not share the entry of a statement
    // reference to the same identity, which reads the supplied relation. Two spellings of one
    // object, such as `t` and `default.t`, also keep separate entries, so each reads the object
    // its own name resolves to.
    suppliedRelationIdentifier: Seq[String] = Nil,
    // Active CHAR/VARCHAR typing mode for v2 views so references in an outer query and nested
    // view bodies with different captured CHAR/VARCHAR settings keep distinct cached view plans.
    charVarcharFirstClassTypes: Boolean = false,
    keepCharVarcharTypesInV2Views: Boolean = false,
    partitionColumnsAsNullable: Boolean = false
)
