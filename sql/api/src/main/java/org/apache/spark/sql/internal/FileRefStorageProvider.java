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

package org.apache.spark.sql.internal;

import java.io.File;
import java.io.InputStream;

import javax.annotation.Nullable;

import org.apache.spark.annotation.Private;
import org.apache.spark.sql.types.FileRef;

/**
 * The storage behind the I/O methods of {@link FileRef}. Internal to Spark.
 *
 * <p>FileRef lives in a module without Hadoop, so it cannot read or write files itself. It finds
 * the one implementation of this interface with {@link java.util.ServiceLoader}; Spark SQL
 * registers one that goes through the Hadoop FileSystem. A JVM without it, such as a Spark Connect
 * client, has no storage, and the methods that need it fail.
 *
 * <p>The methods have the semantics of the FileRef methods of the same names.
 */
@Private
public interface FileRefStorageProvider {

  /** Returns a stream of the bytes that {@code file} refers to. */
  InputStream open(FileRef file);

  /** Returns a local file with the bytes that {@code file} refers to. */
  File asLocalFile(FileRef file);

  /** Writes {@code bytes} to {@code destinationPath} and returns a reference to it. */
  FileRef fromBytes(byte[] bytes, String destinationPath, @Nullable String contentType);

  /** Writes the content of {@code localFile} to {@code destinationPath}. */
  FileRef fromLocalFile(File localFile, String destinationPath, @Nullable String contentType);
}
