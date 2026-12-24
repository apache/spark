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

import org.apache.spark.sql.internal.SQLConf

/**
 * Parses SQL text that Spark stored earlier, such as the signature of a SQL function, a column
 * default or a CHAR/VARCHAR type string, and that the session reading it did not write.
 */
private[sql] object StoredSqlText {

  private val OBJECT_WORD = """(?i)\bobject\b""".r

  /**
   * Runs `parse`, which must parse the stored `text`, so that it accepts OBJECT attributes that
   * differ only in case whatever the current session uses. They were checked when the text was
   * written. Text that does not mention OBJECT is parsed under the current settings as they are.
   *
   * Do not use this for text that a user is introducing, which must be checked.
   */
  def withStoredText[T](text: String)(parse: => T): T = {
    val current = SQLConf.get
    if (current.caseSensitiveAnalysis || OBJECT_WORD.findFirstIn(text).isEmpty) {
      parse
    } else {
      // Copy the settings directly: `clone` rejects removed configs, which the captured conf of a
      // view or SQL function can contain.
      val conf = new SQLConf()
      current.getAllConfs.foreach { case (k, v) => conf.settings.put(k, v) }
      conf.setConf(SQLConf.CASE_SENSITIVE, true)
      SQLConf.withExistingConf(conf)(parse)
    }
  }
}
