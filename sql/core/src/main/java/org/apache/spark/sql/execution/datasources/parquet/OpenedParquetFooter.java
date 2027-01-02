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

package org.apache.spark.sql.execution.datasources.parquet;

import java.util.Optional;

import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.SeekableInputStream;

/**
 * @param rowGroupIndexesOpt the row group indexes of the file, present only when the reader
 *     was asked for them
 */
public record OpenedParquetFooter(
    ParquetMetadata footer,
    HadoopInputFile inputFile,
    Optional<SeekableInputStream> inputStreamOpt,
    Optional<ParquetRowGroupIndexes> rowGroupIndexesOpt) {

  public OpenedParquetFooter(
      ParquetMetadata footer,
      HadoopInputFile inputFile,
      Optional<SeekableInputStream> inputStreamOpt) {
    this(footer, inputFile, inputStreamOpt, Optional.empty());
  }

  public SeekableInputStream inputStream() {
    return inputStreamOpt.get();
  }
}
