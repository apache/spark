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
package org.apache.spark.sql.catalyst.util

/**
 * Marks the parses of SQL text that a user is not introducing: text that Spark stored earlier,
 * such as the signature of a SQL function, a column default or a CHAR/VARCHAR type string, and
 * text that a catalog or connector supplies.
 */
private[sql] object StoredSqlText {

  private val parsingStoredText = ThreadLocal.withInitial[Boolean](() => false)

  private val parsingColumnType = ThreadLocal.withInitial[Boolean](() => false)

  private[sql] def isParsingStoredText: Boolean = parsingStoredText.get()

  private[sql] def isParsingColumnType: Boolean = parsingColumnType.get()

  /**
   * Runs `parse` so that it accepts OBJECT attributes that differ only in case whatever the
   * current session uses: stored text, including text that a catalog or connector supplies, is
   * read as it is. The flag covers every parse `parse` runs on the current thread. Only that
   * check changes: `parse` runs under the current settings, so every other decision of the
   * parser, such as how a quoted-regex column reference matches column names, follows them.
   *
   * Do not use this for text that a user is introducing, which must be checked.
   */
  def withStoredText[T](parse: => T): T = withFlag(parsingStoredText)(parse)

  /**
   * As [[withStoredText]], for the type string in the metadata of a column. The column already
   * has the type, so an OBJECT is accepted when `spark.sql.objectType.enabled` is off as well.
   */
  def withColumnType[T](parse: => T): T = withFlag(parsingColumnType)(withStoredText(parse))

  private def withFlag[T](flag: ThreadLocal[Boolean])(parse: => T): T = {
    val prev = flag.get()
    if (prev) {
      parse
    } else {
      flag.set(true)
      try {
        parse
      } finally {
        flag.set(prev)
      }
    }
  }
}
