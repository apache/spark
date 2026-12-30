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
package org.apache.spark.sql

import java.io.File
import java.net.URI
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, ConcurrentLinkedQueue}
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.{FileStatus, FSDataInputStream, Path, RawLocalFileSystem}
import org.apache.hadoop.fs.impl.OpenFileParameters

import org.apache.spark.TaskContext

/**
 * A local file system for the scheme `drvread` that records each status lookup and open made
 * outside a task, that is where `TaskContext.get()` is null, so a test can tell that the driver
 * read a file that a FILE value refers to, also when a swallowed failure or a result that does not
 * change would hide the read. It counts the opens and the status lookups of each path, in a task
 * or not, so a test can tell that a file is read once, or that its metadata is never looked up.
 * Register it with `fs.drvread.impl` in the session configuration.
 */
class FileTypeDriverAccessFileSystem extends RawLocalFileSystem {

  override def getUri: URI = FileTypeDriverAccessFileSystem.uri

  private def record(operation: String, path: Path): Unit = {
    if (operation == "status") {
      FileTypeDriverAccessFileSystem.countStatus(path)
    } else {
      FileTypeDriverAccessFileSystem.countOpen(path)
    }
    if (TaskContext.get() == null) {
      FileTypeDriverAccessFileSystem.accesses.add(s"$operation ${path.toUri.getPath}")
    }
  }

  override def getFileStatus(path: Path): FileStatus = {
    record("status", path)
    super.getFileStatus(path)
  }

  // `openFile` may open the file through `open`, which is one open.
  private val inOpenFile = new ThreadLocal[java.lang.Boolean]

  override def open(path: Path, bufferSize: Int): FSDataInputStream = {
    if (inOpenFile.get() == null) record("open", path)
    super.open(path, bufferSize)
  }

  override protected def openFileWithOptions(
      path: Path,
      parameters: OpenFileParameters): CompletableFuture[FSDataInputStream] = {
    record("openFile", path)
    inOpenFile.set(true)
    try super.openFileWithOptions(path, parameters) finally inOpenFile.remove()
  }
}

object FileTypeDriverAccessFileSystem {
  private val uri = URI.create("drvread:///")

  private val accesses = new ConcurrentLinkedQueue[String]()

  /** The configuration that registers the file system. */
  val conf: (String, String) =
    "fs.drvread.impl" -> classOf[FileTypeDriverAccessFileSystem].getName

  /** The uri of `file` in the file system that records. */
  def uriOf(file: File): String = "drvread://" + file.getAbsolutePath

  private val opens = new ConcurrentHashMap[String, AtomicInteger]()

  private def countOpen(path: Path): Unit =
    opens.computeIfAbsent(path.toUri.getPath, _ => new AtomicInteger(0)).incrementAndGet()

  /** How many times `file` was opened since the last clear, in a task or not. */
  def opensOf(file: File): Int =
    Option(opens.get(file.getAbsolutePath)).map(_.get()).getOrElse(0)

  private val statuses = new ConcurrentHashMap[String, AtomicInteger]()

  private def countStatus(path: Path): Unit =
    statuses.computeIfAbsent(path.toUri.getPath, _ => new AtomicInteger(0)).incrementAndGet()

  /** How many times the status of `file` was looked up since the last clear, in a task or not. */
  def statusLookupsOf(file: File): Int =
    Option(statuses.get(file.getAbsolutePath)).map(_.get()).getOrElse(0)

  def clear(): Unit = {
    accesses.clear()
    opens.clear()
    statuses.clear()
  }

  /** The accesses of the driver since the last clear. */
  def driverAccesses: Seq[String] = accesses.asScala.toSeq
}
