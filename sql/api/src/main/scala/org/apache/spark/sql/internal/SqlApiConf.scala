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
package org.apache.spark.sql.internal

import java.util.TimeZone

import scala.util.Try

import org.apache.spark.sql.types.{AtomicType, TimestampType}
import org.apache.spark.util.{SparkClassUtils, SparkEnvUtils}

/**
 * Configuration for all objects that are placed in the `sql/api` project. The normal way of
 * accessing this class is through `SqlApiConf.get`. If this code is being used with sql/core then
 * its values are bound to the currently set SQLConf. With Spark Connect, it will default to
 * hardcoded values.
 */
private[sql] trait SqlApiConf {
  def ansiEnabled: Boolean
  def caseSensitiveAnalysis: Boolean
  def maxToStringFields: Int
  def setOpsPrecedenceEnforced: Boolean
  def exponentLiteralAsDecimalEnabled: Boolean
  def enforceReservedKeywords: Boolean
  def doubleQuotedIdentifiers: Boolean
  def singleCharacterPipeOperatorEnabled: Boolean
  def timestampType: AtomicType
  def allowNegativeScaleOfDecimalEnabled: Boolean
  def charVarcharAsString: Boolean
  def preserveCharVarcharTypeInfo: Boolean
  def charVarcharStandardSemantics: Boolean
  def legacySchemaMergeKeepStaleCharVarcharTypeString: Boolean

  /**
   * True when CHAR/VARCHAR may appear as first-class types in schemas and plans (either the
   * legacy preserve path or SQL standard semantics).
   */
  def charVarcharFirstClassTypes: Boolean =
    preserveCharVarcharTypeInfo || charVarcharStandardSemantics
  def datetimeJava8ApiEnabled: Boolean
  def sessionLocalTimeZone: String
  def legacyTimeParserPolicy: LegacyBehaviorPolicy.Value
  def stackTracesInDataFrameContext: Int
  def dataFrameQueryContextEnabled: Boolean
  def legacyAllowUntypedScalaUDFs: Boolean
  def manageParserCaches: Boolean
  def parserDfaCacheFlushThreshold: Int
  def parserDfaCacheFlushRatio: Double
  def legacyParameterSubstitutionConstantsOnly: Boolean
  def legacyIdentifierClauseOnly: Boolean
  def timestampNanosTypesEnabled: Boolean
  def objectTypeEnabled: Boolean
  def isFileTypeEnabled: Boolean
  def isUuidTypeEnabled: Boolean
  def isVectorTypeEnabled: Boolean
  def optionalReferencesEnabled: Boolean
  def allowCreatingUDTFromString: Boolean
  def allowedDynamicUDTClasses: Seq[String]
}

private[sql] object SqlApiConf {
  // Shared keys.
  val ANSI_ENABLED_KEY: String = SqlApiConfHelper.ANSI_ENABLED_KEY
  val LEGACY_TIME_PARSER_POLICY_KEY: String = SqlApiConfHelper.LEGACY_TIME_PARSER_POLICY_KEY
  val CASE_SENSITIVE_KEY: String = SqlApiConfHelper.CASE_SENSITIVE_KEY
  val SESSION_LOCAL_TIMEZONE_KEY: String = SqlApiConfHelper.SESSION_LOCAL_TIMEZONE_KEY
  val ARROW_EXECUTION_USE_LARGE_VAR_TYPES: String =
    SqlApiConfHelper.ARROW_EXECUTION_USE_LARGE_VAR_TYPES
  val LOCAL_RELATION_CACHE_THRESHOLD_KEY: String =
    SqlApiConfHelper.LOCAL_RELATION_CACHE_THRESHOLD_KEY
  val LOCAL_RELATION_CHUNK_SIZE_ROWS_KEY: String =
    SqlApiConfHelper.LOCAL_RELATION_CHUNK_SIZE_ROWS_KEY
  val LOCAL_RELATION_CHUNK_SIZE_BYTES_KEY: String =
    SqlApiConfHelper.LOCAL_RELATION_CHUNK_SIZE_BYTES_KEY
  val LOCAL_RELATION_BATCH_OF_CHUNKS_SIZE_BYTES_KEY: String =
    SqlApiConfHelper.LOCAL_RELATION_BATCH_OF_CHUNKS_SIZE_BYTES_KEY
  val PARSER_DFA_CACHE_FLUSH_THRESHOLD_KEY: String =
    SqlApiConfHelper.PARSER_DFA_CACHE_FLUSH_THRESHOLD_KEY
  val PARSER_DFA_CACHE_FLUSH_RATIO_KEY: String =
    SqlApiConfHelper.PARSER_DFA_CACHE_FLUSH_RATIO_KEY
  val MANAGE_PARSER_CACHES_KEY: String = SqlApiConfHelper.MANAGE_PARSER_CACHES_KEY
  val ALLOW_CREATING_UDT_FROM_STRING: String = SqlApiConfHelper.ALLOW_CREATING_UDT_FROM_STRING
  val ALLOWED_DYNAMIC_UDT_CLASSES: String = SqlApiConfHelper.ALLOWED_DYNAMIC_UDT_CLASSES

  def get: SqlApiConf = SqlApiConfHelper.getConfGetter.get()()

  // Force load SQLConf. This will trigger the installation of a confGetter that points to SQLConf.
  Try(SparkClassUtils.classForName("org.apache.spark.sql.internal.SQLConf$"))
}

/**
 * Defaults configurations used when no other [[SqlApiConf]] getter is set.
 */
private[sql] object DefaultSqlApiConf extends SqlApiConf {
  override def ansiEnabled: Boolean = false
  override def caseSensitiveAnalysis: Boolean = false
  override def maxToStringFields: Int = 50
  override def setOpsPrecedenceEnforced: Boolean = false
  override def exponentLiteralAsDecimalEnabled: Boolean = false
  override def enforceReservedKeywords: Boolean = false
  override def doubleQuotedIdentifiers: Boolean = false
  override def singleCharacterPipeOperatorEnabled: Boolean = true
  override def timestampType: AtomicType = TimestampType
  override def allowNegativeScaleOfDecimalEnabled: Boolean = false
  override def charVarcharAsString: Boolean = false
  override def preserveCharVarcharTypeInfo: Boolean = false
  override def charVarcharStandardSemantics: Boolean = false
  override def legacySchemaMergeKeepStaleCharVarcharTypeString: Boolean = false
  override def datetimeJava8ApiEnabled: Boolean = false
  override def sessionLocalTimeZone: String = TimeZone.getDefault.getID
  override def legacyTimeParserPolicy: LegacyBehaviorPolicy.Value = LegacyBehaviorPolicy.CORRECTED
  override def stackTracesInDataFrameContext: Int = 1
  override def dataFrameQueryContextEnabled: Boolean = true
  override def legacyAllowUntypedScalaUDFs: Boolean = false
  override def manageParserCaches: Boolean = false
  override def parserDfaCacheFlushThreshold: Int = -1
  override def parserDfaCacheFlushRatio: Double = -1.0
  override def legacyParameterSubstitutionConstantsOnly: Boolean = false
  override def legacyIdentifierClauseOnly: Boolean = false
  override def timestampNanosTypesEnabled: Boolean = SparkEnvUtils.isTesting
  override def objectTypeEnabled: Boolean = false
  override def isFileTypeEnabled: Boolean = false
  override def isUuidTypeEnabled: Boolean = false
  override def isVectorTypeEnabled: Boolean = false
  override def optionalReferencesEnabled: Boolean = false
  override def allowCreatingUDTFromString: Boolean = true
  override def allowedDynamicUDTClasses: Seq[String] = Nil
}
