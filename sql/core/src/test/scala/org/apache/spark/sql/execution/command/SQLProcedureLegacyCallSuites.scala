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

package org.apache.spark.sql.execution.command

// The suites of SQL stored procedures, run with a CALL that runs during analysis, as the legacy
// config `spark.sql.legacy.runCallDuringAnalysis` does. The suites themselves run it when the
// statement executes.

class SQLProcedureCallLegacySuite extends SQLProcedureCallSuite {
  override protected def runCallDuringAnalysis: Boolean = true
}

class SQLProcedureCallBoundariesLegacySuite extends SQLProcedureCallBoundariesSuite {
  override protected def runCallDuringAnalysis: Boolean = true
}

class SQLStoredProcedureLegacyCallSuite extends SQLStoredProcedureSuite {
  override protected def runCallDuringAnalysis: Boolean = true
}

class SQLStoredProcedureWithHandlersLegacyCallSuite extends SQLStoredProcedureWithHandlersSuite {
  override protected def runCallDuringAnalysis: Boolean = true
}

class SQLStoredProcedureWithCursorsLegacyCallSuite extends SQLStoredProcedureWithCursorsSuite {
  override protected def runCallDuringAnalysis: Boolean = true
}

class SQLProcedureCollationScopeLegacyCallSuite extends SQLProcedureCollationScopeSuite {
  override protected def runCallDuringAnalysis: Boolean = true
}
