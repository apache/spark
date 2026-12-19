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

package org.apache.spark.sql.execution.datasources

import java.io.{Closeable, File, FileOutputStream, InputStream, PushbackInputStream}
import java.nio.ByteBuffer
import java.nio.channels.{NonWritableChannelException, SeekableByteChannel}
import java.util.Locale
import java.util.concurrent.atomic.AtomicBoolean
import java.util.regex.Pattern
import java.util.zip.GZIPInputStream

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.commons.compress.archivers.ArchiveEntry
import org.apache.commons.compress.archivers.sevenz.SevenZFile
import org.apache.commons.compress.archivers.tar.{TarArchiveEntry, TarArchiveInputStream, TarConstants}
import org.apache.commons.compress.archivers.zip.{ZipArchiveEntry, ZipFile}
import org.apache.commons.io.ByteOrderMark
import org.apache.commons.io.input.{BOMInputStream, CloseShieldInputStream}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FSDataInputStream, Path}
import org.apache.hadoop.io.Text
import org.apache.hadoop.util.LineReader

import org.apache.spark.{SparkEnv, TaskContext}
import org.apache.spark.internal.Logging
import org.apache.spark.io.HadoopCodecStreams
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.catalyst.{ArchivePathFilter, InternalRow}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.{HadoopFSUtils, TaskCompletionListener, Utils}

/**
 * Mixed into a file-based data source to let it read tar/zip/7z archives of its files, treating an
 * archive like a directory of the entries it contains. Schema inference is left to each format.
 */
trait SupportsArchiveFormat extends Logging {

  /**
   * Splits one already-decompressed archive entry's bytes into lines (`None` separator = detect
   * line breaks), yielding each line as [[Text]] without the trailing separator. Does not close the
   * entry stream (the reader owns it).
   */
  protected def lineIterator(
      in: InputStream,
      lineSeparatorInRead: Option[Array[Byte]]): Iterator[Text] = {
    // Strip a leading BOM (LineReader does not) so lines match the non-archive read path.
    val bomInputStream = BOMInputStream.builder()
      .setInputStream(in)
      .setByteOrderMarks(
        ByteOrderMark.UTF_8,
        ByteOrderMark.UTF_16LE,
        ByteOrderMark.UTF_16BE,
        ByteOrderMark.UTF_32LE,
        ByteOrderMark.UTF_32BE)
      .setInclude(false)
      .get()
    val reader = lineSeparatorInRead match {
      case Some(sep) => new LineReader(bomInputStream, sep)
      case _ => new LineReader(bomInputStream)
    }
    new Iterator[Text] {
      private val text = new Text()
      private var finished = false
      private var hasValue = false

      override def hasNext: Boolean = {
        if (!finished && !hasValue) {
          finished = reader.readLine(text) == 0
          hasValue = !finished
        }
        !finished
      }

      override def next(): Text = {
        if (!hasNext) throw new NoSuchElementException
        hasValue = false
        text
      }
    }
  }

  /** Which archive entries are data files of this format; others are skipped. */
  protected def archiveEntryFilter(name: String): Boolean =
    throw new UnsupportedOperationException(
      s"${getClass.getName} does not support random-access archive reads")

  /**
   * Reads an archive by unpacking each entry to a temp file and applying `readEntry`, for a
   * format that needs a complete file on disk (random access).
   *
   * @param file              the archive as a [[PartitionedFile]]
   * @param conf              Hadoop configuration used to open the archive
   * @param tempPrefix        prefix for the per-task temp dir the entries are unpacked into
   * @param archivePathFilter optional glob matched against the entry's full path
   * @param readEntry         reads one unpacked entry file into rows
   * @return iterator of rows across all entries
   */
  protected def readLocalizedEntries(
      file: PartitionedFile,
      conf: Configuration,
      tempPrefix: String,
      archivePathFilter: Option[ArchivePathFilter])(
      readEntry: PartitionedFile => Iterator[InternalRow]): Iterator[InternalRow] = {
    val tempDir = Utils.createTempDir(Utils.getLocalDir(SparkEnv.get.conf), tempPrefix)
    // Register cleanup before constructing `entries`, which can throw before returning an iterator
    // that FileScanRDD could close.
    Option(TaskContext.get()).foreach(_.addTaskCompletionListener[Unit] { _ =>
      Utils.deleteRecursively(tempDir)
    })
    val entries =
      try SupportsArchiveFormat.localizeEntries(
        file.toPath, conf, tempDir, archiveEntryFilter, archivePathFilter)
      catch {
        case NonFatal(e) =>
          Utils.deleteRecursively(tempDir)
          throw e
      }

    // Element type is `Object`, not `InternalRow`: a batch scan yields `ColumnarBatch`.
    val rows = new Iterator[Object] with Closeable {
      private var current: Iterator[Object] = Iterator.empty
      private var currentFile: File = _
      private var done = false

      private def releaseCurrent(): Unit = {
        current match {
          case c: Closeable => try c.close() catch { case NonFatal(_) => }
          case _ =>
        }
        current = Iterator.empty
        if (currentFile != null) {
          currentFile.delete()
          currentFile = null
        }
      }

      // Advance on `hasNext`, not `next`, so a reader reusing a mutable batch is not probed early.
      private def advance(): Unit = {
        while (!done && !current.hasNext) {
          releaseCurrent()
          if (entries.hasNext) {
            val (_, entryFile) = entries.next()
            currentFile = entryFile
            current = readEntry(file.copy(
              filePath = SparkPath.fromUri(entryFile.toURI),
              start = 0L,
              length = entryFile.length(),
              fileSize = entryFile.length(),
              modificationTime = file.modificationTime)).asInstanceOf[Iterator[Object]]
          } else {
            done = true
          }
        }
      }

      override def hasNext: Boolean = {
        advance()
        !done
      }

      override def next(): Object = {
        if (!hasNext) throw new NoSuchElementException
        current.next()
      }

      override def close(): Unit = {
        done = true
        releaseCurrent()
        entries match {
          case c: Closeable => try c.close() catch { case NonFatal(_) => }
          case _ =>
        }
      }
    }

    rows.asInstanceOf[Iterator[InternalRow]]
  }

}

object SupportsArchiveFormat {

  // Basename chars unsafe in a temp file name; precompiled since it runs per entry.
  private val unsafeEntryNameChars = Pattern.compile("[^A-Za-z0-9._-]")

  /**
   * Whether the file path is a supported archive format.
   */
  def isArchivePath(path: Path): Boolean = isArchiveFileName(path.getName)

  /**
   * Whether a file name is a supported archive format. Takes the name rather than a [[Path]] so it
   * can be called on an archive entry's name, which is an arbitrary string that [[Path]] would
   * misparse (e.g. a colon reads as a URI scheme).
   *
   * @param name the file name to test, with or without leading directories
   * @return true if the name ends in a supported archive extension
   */
  def isArchiveFileName(name: String): Boolean = {
    val lower = name.toLowerCase(Locale.ROOT)
    lower.endsWith(".tar") || lower.endsWith(".tar.gz") || lower.endsWith(".tgz") ||
      lower.endsWith(".zip") || lower.endsWith(".7z")
  }

  /**
   * Fails when the `decompression` read option is set for the archive at `path`. The option is
   * not supported for archives (yet): a container is always decoded based on its file name
   * extension, so fail rather than silently ignore the option. Called while planning the scan so
   * the error is raised on the driver and is not swallowed by `ignoreCorruptFiles`.
   */
  def checkNoDecompressionCodec(path: Path, decompressionCodec: Option[String]): Unit = {
    if (decompressionCodec.isDefined) {
      throw QueryExecutionErrors.decompressionCodecForArchiveUnsupportedError(path.toString)
    }
  }

  /**
   * [[checkNoDecompressionCodec]] for every archive among `inputPaths`. Called by the
   * archive-aware schema inference paths on the driver, before their inference tasks open any
   * archive, so inference fails with the same error as the scan instead of a task failure that
   * `ignoreCorruptFiles` could swallow.
   */
  def checkNoDecompressionCodecForArchives(
      inputPaths: Seq[FileStatus],
      decompressionCodec: Option[String]): Unit = {
    if (decompressionCodec.isDefined) {
      inputPaths.iterator.map(_.getPath).find(isArchivePath)
        .foreach(checkNoDecompressionCodec(_, decompressionCodec))
    }
  }

  /** An archive's entries as lazy `(entry, stream)` pairs; closing releases the container. */
  private type ArchiveEntries = Iterator[(ArchiveEntry, InputStream)] with Closeable

  /**
   * Opens the archive at `path`, selecting the container by extension and exposing its entries as
   * `(entry, stream)` pairs.
   */
  private def openArchiveStream(path: Path, conf: Configuration): ArchiveEntries = {
    // Backstop for any path that opens an archive without one of the driver-side checks above.
    checkNoDecompressionCodec(path, Option(conf.get(HadoopCodecStreams.DECOMPRESSION_CODEC_CONF)))
    val name = path.getName.toLowerCase(Locale.ROOT)
    name match {
      case n if n.endsWith(".tar") || n.endsWith(".tar.gz") || n.endsWith(".tgz") =>
        openTarStream(path, conf)
      case n if n.endsWith(".zip") =>
        openZipStream(path, conf)
      case n if n.endsWith(".7z") =>
        openSevenZStream(path, conf)
      case _ =>
        throw new IllegalArgumentException(
          s"$path is not a supported archive (expected .tar, .tar.gz, .tgz, .zip, or .7z)")
    }
  }

  /** Opens a `.tar`/`.tar.gz`/`.tgz` archive, streaming its entries through one forward cursor. */
  private def openTarStream(path: Path, conf: Configuration): ArchiveEntries = {
    val gzipped = path.getName.toLowerCase(Locale.ROOT).endsWith(".tgz")
    val base = CodecStreams.createInputStreamWithCloseResource(conf, path)
    try {
      // GZIPInputStream reads the gzip header in its constructor, so a corrupt archive can throw
      // here -- after `base` is already open -- and `base` must not leak.
      val tar = new TarArchiveInputStream(if (gzipped) new GZIPInputStream(base) else base)
      val entries = Iterator.continually(tar.getNextEntry).takeWhile(_ != null)
        .map((_, tar: InputStream))
      closeable(entries, () => tar.close())
    } catch {
      case NonFatal(e) =>
        try base.close() catch { case NonFatal(_) => }
        throw e
    }
  }

  /** Pairs an entry iterator with the resource it reads from, closed when the caller is done. */
  private def closeable(
      entries: Iterator[(ArchiveEntry, InputStream)],
      closeFn: () => Unit): ArchiveEntries =
    new Iterator[(ArchiveEntry, InputStream)] with Closeable {
      override def hasNext: Boolean = entries.hasNext
      override def next(): (ArchiveEntry, InputStream) = entries.next()
      override def close(): Unit = closeFn()
    }

  /**
   * Opens an archive nested inside an already-open entry, reading from that entry's stream.
   *
   * @param name        the entry's full name (`outer!/inner` when it is itself nested), which
   *                    selects the container by extension
   * @param in          the entry's byte stream, positioned at the entry start; closing the result
   *                    closes it, so pass a close-shielded stream
   * @param conf        Hadoop configuration used to open a spilled container
   * @param archivePath the top-level archive path, reported when the entry is not a readable tar
   * @return the nested archive's entries; closing it releases the container and any spilled file
   */
  private def openNestedArchiveStream(
      name: String,
      in: InputStream,
      conf: Configuration,
      archivePath: Path): ArchiveEntries = {
    val n = name.toLowerCase(Locale.ROOT)
    if (n.endsWith(".tar") || n.endsWith(".tar.gz") || n.endsWith(".tgz")) {
      // No codec layer decompresses `in` here, unlike the path-based tar open, so unwrap gzip
      // directly. Closing the returned entries closes `in`, so the caller passes a close-shielded
      // stream that leaves the enclosing container open.
      val gzipped = n.endsWith(".tar.gz") || n.endsWith(".tgz")
      val tar = new TarArchiveInputStream(
        if (gzipped) new GZIPInputStream(new ReadAheadAvailableInputStream(in)) else in)
      var first = true
      val entries = Iterator.continually {
        val entry = tar.getNextEntry
        // TarArchiveInputStream reads 1 to 511 bytes, too few for a tar header, as an empty
        // archive, which would drop such an entry without an error.
        val read = tar.getBytesRead
        if (first && entry == null && read > 0 && read < TarConstants.DEFAULT_RCDSIZE) {
          throw QueryExecutionErrors.cannotReadNestedTarArchive(name, archivePath.toString, read)
        }
        first = false
        entry
      }.takeWhile(_ != null).map((_, tar: InputStream))
      closeable(entries, () => tar.close())
    } else {
      // Unlike tar, zip and 7z read their index by seeking, which an entry stream cannot do, so the
      // entry is spilled to a local file and opened from there. The copy takes local disk equal to
      // the nested archive's size while it is read, and a chain of nested zip or 7z archives holds
      // one copy per level.
      val localDir = Utils.createTempDir(Utils.getLocalDir(SparkEnv.get.conf), "nested-archive")
      try {
        val local = copyEntryToLocalFile(in, localDir, name)
        val nested = openArchiveStream(new Path(local.toURI), conf)
        closeable(nested, () => {
          try {
            nested.close()
          } finally {
            Utils.deleteRecursively(localDir)
          }
        })
      } catch {
        case NonFatal(e) =>
          Utils.deleteRecursively(localDir)
          throw e
      }
    }
  }

  /** Opens a `.7z` archive by seeking. */
  private def openSevenZStream(path: Path, conf: Configuration): ArchiveEntries = {
    val fs = path.getFileSystem(conf)
    val length = fs.getFileStatus(path).getLen
    var channel: SeekableByteChannel = null
    var sevenZ: SevenZFile = null
    try {
      channel = new HadoopSeekableByteChannel(fs.open(path), length)
      sevenZ = SevenZFile.builder().setSeekableByteChannel(channel).get()
      // SevenZFile is a forward cursor: one stream serves whichever entry getNextEntry selects.
      val entryStream = new SevenZEntryInputStream(sevenZ)
      val entries = Iterator.continually(sevenZ.getNextEntry).takeWhile(_ != null)
        .map((_, entryStream))
      closeable(entries, () => {
        try {
          sevenZ.close()
        } finally {
          channel.close()
        }
      })
    } catch {
      case NonFatal(e) =>
        Utils.closeQuietly(sevenZ)
        Utils.closeQuietly(channel)
        throw e
    }
  }

  /** Opens a `.zip` archive by seeking, reading the central directory first. */
  private def openZipStream(path: Path, conf: Configuration): ArchiveEntries = {
    val fs = path.getFileSystem(conf)
    val length = fs.getFileStatus(path).getLen
    var channel: SeekableByteChannel = null
    var zipFile: ZipFile = null
    try {
      channel = new HadoopSeekableByteChannel(fs.open(path), length)
      zipFile = ZipFile.builder().setSeekableByteChannel(channel).get()
      var current: InputStream = null
      def closeCurrentStream(): Unit = if (current != null) {
        try current.close() catch { case NonFatal(_) => }
        current = null
      }
      // Open each entry's stream lazily, on first read, so an entry that is never read (a
      // directory, a name the path filters drop, or one a format's `entryFilter` rejects) is never
      // opened and cannot fail the read with CANNOT_READ_ZIP_ENTRY. Opening an entry releases the
      // previous one's inflater.
      val entries = zipFile.getEntries.asScala.map { entry =>
        val stream = new InputStream {
          private var delegate: InputStream = _
          private def open(): InputStream = {
            if (delegate == null) {
              closeCurrentStream()
              if (!zipFile.canReadEntryData(entry)) {
                throw QueryExecutionErrors.cannotReadZipEntry(entry.getName, path.toString)
              }
              delegate = zipFile.getInputStream(entry)
              current = delegate
            }
            delegate
          }
          override def read(): Int = open().read()
          override def read(b: Array[Byte], off: Int, len: Int): Int = open().read(b, off, len)
        }
        (entry: ArchiveEntry, stream)
      }
      closeable(entries, () => {
        try {
          closeCurrentStream()
          zipFile.close()
        } finally {
          channel.close()
        }
      })
    } catch {
      case NonFatal(e) =>
        Utils.closeQuietly(zipFile)
        Utils.closeQuietly(channel)
        throw e
    }
  }

  /**
   * Whether a kept entry is opened as a nested archive rather than passed to `parseEntry`: its name
   * ends in a supported archive extension and it holds data, unlike a tar or zip link entry.
   *
   * @param entry                       the archive entry to test
   * @param keepNestedArchivesAsEntries the legacy setting that opens no entry as an archive
   */
  private def opensAsNestedArchive(
      entry: ArchiveEntry,
      keepNestedArchivesAsEntries: Boolean): Boolean = {
    val holdsData = entry match {
      case tar: TarArchiveEntry => !tar.isSymbolicLink && !tar.isLink
      case zip: ZipArchiveEntry => !zip.isUnixSymlink
      case _ => true
    }
    !keepNestedArchivesAsEntries && holdsData && isArchiveFileName(entry.getName)
  }

  /**
   * Whether an entry is a directory or a name Spark's file listing would filter out, so archive
   * reads match a loose-file scan, or an entry `archivePathFilter` excludes.
   *
   * @param entry                   the archive entry to test
   * @param opensAsArchive          whether the entry is opened as a nested archive if kept (see
   *                                [[opensAsNestedArchive]])
   * @param namePrefix              prefix of the entry's full path, "" unless its archive is nested
   * @param ignoredPathSegmentRegex per-segment filter matched against each `/`-separated component
   * @param archivePathFilter       optional glob matched against the entry's full path
   * @return true if the entry is a directory, any path component is filtered out, or
   *         `archivePathFilter` excludes it: an entry opened as a nested archive is excluded only
   *         when the glob's leading literal part rules out every path beneath it, and any other
   *         entry when its full path does not match the glob
   */
  private def shouldSkipEntry(
      entry: ArchiveEntry,
      opensAsArchive: Boolean,
      namePrefix: String,
      ignoredPathSegmentRegex: Pattern,
      archivePathFilter: Option[ArchivePathFilter]): Boolean = {
    if (entry.isDirectory) return true
    val name = entry.getName
    // A nested archive is a container, like a directory: the glob selects the entries inside it.
    val excluded = archivePathFilter.exists { filter =>
      if (opensAsArchive) !filter.mayMatchUnder(namePrefix + name + "!/")
      else !filter.matches(namePrefix + name)
    }
    if (excluded) return true
    name.split("/").exists(c =>
      c.nonEmpty && HadoopFSUtils.shouldFilterOutPathName(c, ignoredPathSegmentRegex))
  }

  /**
   * Streams the archive at `path` entry by entry, applying `parseEntry` to each non-skipped
   * `(entry, stream)` and concatenating the results. A kept entry that is itself an archive (its
   * name ends in a supported archive extension and it holds data rather than being a link) is
   * opened instead, and its entries are streamed through the same skip rules and `parseEntry`
   * under the composed `outer!/inner` name; meeting a nested archive at
   * `spark.sql.files.archive.reader.maxNestingDepth` levels, read from `conf`, throws
   * `MAX_ARCHIVE_DEPTH_EXCEEDED`. When
   * `spark.sql.legacy.files.archive.reader.keepNestedArchivesAsEntries` is true in `conf`, such an
   * entry is passed to `parseEntry` like any other.
   *
   * @param path                    the archive path
   * @param conf                    Hadoop configuration used to open the archive
   * @param ignoredPathSegmentRegex per-segment filter for entries to skip (defaults to the
   *                                `InMemoryFileIndex` filter); pass a custom one to match a
   *                                loose-file scan
   * @param archivePathFilter       optional glob matched against the entry's full path, which for
   *                                an entry of a nested archive is its `outer!/inner` name
   * @param parseEntry              turns one entry's `(entry, stream)` into an iterator of results
   * @return the concatenated results of `parseEntry` across kept entries, including the entries
   *         of nested archives, lazily one entry at a time
   */
  def readArchiveEntries[T](
      path: Path,
      conf: Configuration,
      ignoredPathSegmentRegex: Pattern = HadoopFSUtils.defaultIgnoredPathSegmentRegexPattern,
      archivePathFilter: Option[ArchivePathFilter])(
      parseEntry: (ArchiveEntry, InputStream) => Iterator[T]): Iterator[T] = {
    // Read from `conf`, which carries the session's SQL confs, rather than `SQLConf.get`: schema
    // inference also opens archives on threads and in jobs the session conf does not reach.
    val maxDepth = conf.getInt(SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.key,
      SQLConf.ARCHIVE_READER_MAX_NESTING_DEPTH.defaultValue.get)
    val keepNestedArchivesAsEntries = conf.getBoolean(
      SQLConf.LEGACY_ARCHIVE_READER_KEEP_NESTED_ARCHIVES_AS_ENTRIES.key,
      SQLConf.LEGACY_ARCHIVE_READER_KEEP_NESTED_ARCHIVES_AS_ENTRIES.defaultValue.get)
    val archive = openArchiveStream(path, conf)
    // One listener for the whole read: TaskContext keeps a listener until the task ends, so one
    // per nested archive would keep every closed nested container referenced until then.
    val openLevels = new OpenArchiveLevels
    Option(TaskContext.get())
      .foreach(_.addTaskCompletionListener(new CloseArchiveLevelsListener(openLevels)))
    streamEntries(
      archive, path, conf, "", 1, maxDepth, keepNestedArchivesAsEntries,
      ignoredPathSegmentRegex, archivePathFilter, openLevels)(parseEntry)
  }

  /**
   * Streams one open `archive`, applying `parseEntry` to each non-skipped entry. An entry that is
   * itself an archive recurses instead, bounded by `maxDepth`.
   *
   * @param path       the top-level archive path, reported when the depth limit stops a read
   * @param namePrefix nested-entry name prefix ("" at the top, `outer!/` inside the first nested
   *                   archive and `outer!/inner!/` one level deeper), composing the full
   *                   `outer!/inner!/leaf` name each entry reports
   * @param depth      1 for the top-level archive, incremented on each recursion
   * @param maxDepth   recursion ceiling; meeting a nested archive at it fails the read. It bounds
   *                   nesting depth, not how much an archive expands to.
   * @param keepNestedArchivesAsEntries the legacy setting that opens no entry as an archive
   * @param openLevels the read's open levels, which this level joins until it is closed
   */
  // scalastyle:off argcount
  private def streamEntries[T](
      archive: ArchiveEntries,
      path: Path,
      conf: Configuration,
      namePrefix: String,
      depth: Int,
      maxDepth: Int,
      keepNestedArchivesAsEntries: Boolean,
      ignoredPathSegmentRegex: Pattern,
      archivePathFilter: Option[ArchivePathFilter],
      openLevels: OpenArchiveLevels)(
      parseEntry: (ArchiveEntry, InputStream) => Iterator[T]): Iterator[T] = {
    val level = new Closeable {
      // The task-completion listener may close the level from another thread.
      private val closed = new AtomicBoolean(false)
      override def close(): Unit = if (closed.compareAndSet(false, true)) {
        openLevels.remove(this)
        try archive.close() catch { case NonFatal(_) => }
      }
    }
    openLevels.add(level)

    def cleanup(): Unit = level.close()

    val entries = new Iterator[T] with Closeable {
      private var currentIter: Iterator[T] = Iterator.empty
      private var done = false

      // Advance on `hasNext`, not eagerly in `next`: a parser that reuses a mutable row would have
      // an early probe overwrite the returned row before the caller copies it.
      private def advance(): Unit = {
        while (!done && !currentIter.hasNext) {
          currentIter match {
            case c: Closeable => try c.close() catch { case NonFatal(_) => }
            case _ =>
          }
          var next: (ArchiveEntry, InputStream) = null
          var nextOpensAsArchive = false
          while (next == null && archive.hasNext) {
            val entry = archive.next()
            val opensAsArchive = opensAsNestedArchive(entry._1, keepNestedArchivesAsEntries)
            if (!shouldSkipEntry(entry._1, opensAsArchive, namePrefix, ignoredPathSegmentRegex,
                archivePathFilter)) {
              next = entry
              nextOpensAsArchive = opensAsArchive
            }
          }
          if (next == null) {
            done = true
            cleanup()
          } else {
            // A top-level entry keeps its own class, so a parser that matches on it (binaryFile
            // sizes a sparse tar entry by its real size) sees the container's entry type.
            val entry =
              if (namePrefix.isEmpty) next._1 else new PrefixedArchiveEntry(next._1, namePrefix)
            // Tar and 7z skip any unread remainder of the entry when the cursor advances; zip
            // closes the entry's stream when the next entry is opened.
            val stream = CloseShieldInputStream.wrap(next._2)
            currentIter = if (nextOpensAsArchive) {
              if (depth >= maxDepth) {
                throw QueryExecutionErrors.maxArchiveDepthExceeded(
                  entry.getName, path.toString, maxDepth)
              }
              streamEntries(
                openNestedArchiveStream(entry.getName, stream, conf, path),
                path, conf, s"${entry.getName}!/", depth + 1, maxDepth,
                keepNestedArchivesAsEntries, ignoredPathSegmentRegex, archivePathFilter,
                openLevels)(parseEntry)
            } else {
              parseEntry(entry, stream)
            }
          }
        }
      }

      // `advance` returns only once `done` is set or `currentIter.hasNext` has returned true, so
      // each level asks its child once: asking again would double the calls per nesting level.
      override def hasNext: Boolean = {
        advance()
        !done
      }

      override def next(): T = {
        if (!hasNext) throw new NoSuchElementException
        currentIter.next()
      }

      override def close(): Unit = {
        done = true
        // A nested archive's iterator owns its own container and spill directory, so releasing it
        // is not covered by this level's cleanup.
        currentIter match {
          case c: Closeable => try c.close() catch { case NonFatal(_) => }
          case _ =>
        }
        currentIter = Iterator.empty
        cleanup()
      }
    }

    // Open the first entry eagerly so a corrupt-archive failure surfaces here, not at first
    // `hasNext`. The caller then holds no iterator to close, and a driver-side caller (e.g. Avro
    // header inference) has no task-completion listener, so close the stream here before rethrow.
    try {
      entries.hasNext
    } catch {
      case NonFatal(e) =>
        cleanup()
        throw e
    }
    entries
  }
  // scalastyle:on argcount

  /**
   * Copies one archive entry's bytes to a fresh temp file under localDir.
   *
   * @param in        the entry's byte stream, positioned at the entry start
   * @param localDir  directory the temp file is created under
   * @param entryName the entry's archive path; its sanitized basename names the temp file
   * @return the temp [[File]] holding the entry's bytes
   */
  def copyEntryToLocalFile(in: InputStream, localDir: File, entryName: String): File = {
    val rawBasename = entryName.substring(entryName.lastIndexOf('/') + 1)
    val basename = unsafeEntryNameChars.matcher(rawBasename).replaceAll("_")
    val local = File.createTempFile("archive-entry-", "-" + basename, localDir)
    val out = new FileOutputStream(local)
    try Utils.copyStream(in, out) finally out.close()
    local
  }

  /**
   * Materializes each entry passing `entryFilter` to a fresh temp file under `localDir`, lazily one
   * at a time. Yields `(entryName, localFile)`; the caller owns deleting each file. On the
   * companion so executor-side callers (a format's distributed archive inference) can use it
   * without a trait instance.
   *
   * @param path              the archive path
   * @param conf              Hadoop configuration used to open the archive
   * @param localDir          directory the per-entry temp files are created under
   * @param entryFilter       which entry names to keep
   * @param archivePathFilter optional glob matched against the entry's full path
   */
  def localizeEntries(
      path: Path,
      conf: Configuration,
      localDir: File,
      entryFilter: String => Boolean,
      archivePathFilter: Option[ArchivePathFilter]): Iterator[(String, File)] =
    readArchiveEntries(path, conf, archivePathFilter = archivePathFilter) { (entry, in) =>
      val name = entry.getName
      if (entryFilter(name)) {
        Iterator.single((name, copyEntryToLocalFile(in, localDir, name)))
      } else {
        Iterator.empty
      }
    }

}

/**
 * An entry reported under a nested archive, whose name carries the full `outer!/inner!/leaf` path.
 *
 * @param entry  the underlying entry, delegated to for everything but the name
 * @param prefix the composed prefix of the archives this entry is nested inside
 */
private class PrefixedArchiveEntry(entry: ArchiveEntry, prefix: String) extends ArchiveEntry {
  override def getName: String = prefix + entry.getName
  // The stream of a sparse tar entry yields its real size, larger than the stored size.
  override def getSize: Long = entry match {
    case tarEntry: TarArchiveEntry => tarEntry.getRealSize
    case e => e.getSize
  }
  override def isDirectory: Boolean = entry.isDirectory
  override def getLastModifiedDate: java.util.Date = entry.getLastModifiedDate
}

/**
 * The archive levels one read holds open, at most one per nesting level: the top-level archive and
 * the nested archives being read inside it. A level leaves when it is closed, so the read's single
 * task-completion listener closes only the levels still open, innermost first. The listener can run
 * on another thread than the one reading (rdd.pipe and SQL TRANSFORM read their input on a writer
 * thread the task does not wait for), so the levels are guarded by this object's lock, and a level
 * added after the listener ran is closed at once.
 */
private class OpenArchiveLevels {
  // Innermost first: a nested level opens after the level holding it and closes before it.
  private val levels = new java.util.ArrayDeque[Closeable]()
  private var closed = false

  def add(level: Closeable): Unit = {
    val closeNow = synchronized {
      if (!closed) levels.push(level)
      closed
    }
    if (closeNow) closeQuietly(level)
  }

  def remove(level: Closeable): Unit = synchronized { levels.removeFirstOccurrence(level) }

  /** Closes the levels still open, innermost first; a level added afterwards is closed at once. */
  def closeAll(): Unit = {
    val drained = synchronized {
      closed = true
      Iterator.continually(levels.poll()).takeWhile(_ != null).toList
    }
    // Closing a level removes it from the registry, so no lock is held while it closes.
    drained.foreach(closeQuietly)
  }

  /** The number of levels still open. */
  def openLevelCount: Int = synchronized { levels.size }

  private def closeQuietly(level: Closeable): Unit = try level.close() catch { case NonFatal(_) => }
}

/**
 * Closes a read's open archive levels when its task completes.
 *
 * @param levels the levels the read holds open
 */
private class CloseArchiveLevelsListener(val levels: OpenArchiveLevels)
  extends TaskCompletionListener {
  override def onTaskCompletion(context: TaskContext): Unit = levels.closeAll()
}

/**
 * Adapter for [[FSDataInputStream]] to [[SeekableByteChannel]].
 *
 * @param in     the underlying seekable Hadoop stream
 * @param length the file's size in bytes
 */
private class HadoopSeekableByteChannel(in: FSDataInputStream, length: Long)
  extends SeekableByteChannel {

  private var open = true

  override def read(dst: ByteBuffer): Int = {
    val len = dst.remaining()
    if (len == 0) return 0
    // Read straight into dst's backing array when it exposes one, avoiding a per-call copy.
    if (dst.hasArray) {
      val n = in.read(dst.array(), dst.arrayOffset() + dst.position(), len)
      if (n > 0) dst.position(dst.position() + n)
      n
    } else {
      val buf = new Array[Byte](len)
      val n = in.read(buf, 0, len)
      if (n > 0) dst.put(buf, 0, n)
      n
    }
  }

  override def position(): Long = in.getPos
  override def position(newPosition: Long): SeekableByteChannel = { in.seek(newPosition); this }
  override def size(): Long = length
  override def isOpen: Boolean = open
  override def close(): Unit = { open = false; in.close() }

  override def write(src: ByteBuffer): Int = throw new NonWritableChannelException
  override def truncate(size: Long): SeekableByteChannel = throw new NonWritableChannelException
}

/**
 * Reports a byte as available whenever one can still be read, reading ahead by one byte. On JDKs
 * with the JDK-7036144 behavior, such as JDK 17.0.15 and JDK 21.0.7, [[GZIPInputStream]] stops at
 * the end of a gzip member when `available()` is 0, as it is for a zip or 7z entry stream, so a
 * multi-member gzip would decode only partway.
 *
 * @param in the stream to read
 */
private class ReadAheadAvailableInputStream(in: InputStream) extends PushbackInputStream(in, 1) {
  override def available(): Int = super.available() match {
    case 0 =>
      val b = read()
      if (b < 0) {
        0
      } else {
        unread(b)
        1
      }
    case n => n
  }
}

/**
 * Exposes the current [[SevenZFile]] entry's bytes as a plain forward [[InputStream]].
 *
 * @param sevenZ the 7z file, positioned at the current entry
 */
private class SevenZEntryInputStream(sevenZ: SevenZFile) extends InputStream {
  override def read(): Int = sevenZ.read()
  override def read(b: Array[Byte], off: Int, len: Int): Int = sevenZ.read(b, off, len)
}
