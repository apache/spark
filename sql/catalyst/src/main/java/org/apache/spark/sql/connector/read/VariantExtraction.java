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

import java.io.Serializable;

import org.apache.spark.annotation.Experimental;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.Metadata;

/**
 * Variant extraction information that describes a single field extraction from a variant column.
 * <p>
 * This interface captures the information needed by data sources to optimize reading variant
 * columns. Each instance represents one field extraction operation (e.g., from variant_get or
 * try_variant_get).
 * <p>
 * For example, if a query contains `variant_get(v, '$.a', 'int')`, this would be represented
 * as a VariantExtraction with columnName=["v"], path="$.a", and expectedDataType=IntegerType.
 * <p>
 * When the expected data type holds a map whose key collation lacks binary equality, such as
 * {@code MAP<STRING COLLATE UTF8_LCASE, INT>}, two field names of an object can be equal under
 * that collation, so Spark applies {@code spark.sql.mapKeyDedupPolicy} to them itself and does
 * not push such an extraction down, unless {@code spark.sql.legacy.castMapAllowDuplicateKeys} is
 * true, in which case the extraction keeps every field.
 * <p>
 * A path can have the array wildcard {@code [*]}, which matches every element of an array, and
 * never the fields of an object. The extracted value is then a variant array of all the values
 * that the path matches, in order and without the elements that have no match, which the expected
 * data type applies to as a whole. It is an empty array if no value matches, and null if there is
 * no array at the first {@code [*]}. Several {@code [*]} give one flat array. A data source that
 * does not evaluate such a path this way must not accept the extraction.
 *
 * @since 4.1.0
 */
@Experimental
public interface VariantExtraction extends Serializable {
  /**
   * Returns the path to the variant column. For top-level variant columns, this is a single
   * element array containing the column name. For nested variant columns within structs,
   * this is an array representing the path (e.g., ["structCol", "innerStruct", "variantCol"]).
   */
  String[] columnName();

  /**
   * Returns the expected data type for the extracted value.
   * This is the target type specified in variant_get (e.g., IntegerType, StringType).
   */
  DataType expectedDataType();

  /**
   * Returns the metadata associated with this variant extraction.
   * This may include additional information needed by the data source:
   * - "path": the extraction path from variant_get or try_variant_get.
   *           This follows JSON path syntax (e.g., "$.a", "$.b.c", "$[0]", "$.a[*].b").
   * - "failOnError": whether the extraction to expected data type should throw an exception
   *                  or return null if the cast fails.
   * - "timeZoneId": a string identifier of a time zone. It is required by timestamp-related casts.
   * - "legacyPathBackslashAsLiteral": whether backslashes in bracket-quoted keys are literal.
   *   If false, decodes \\, \/, \b, \f, \n, \r, \t, Unicode and enclosing-quote escapes.
   *   Unknown escapes and unpaired surrogate escapes stay literal. Dot-notation keys are unchanged.
   *
   */
  Metadata metadata();
}
