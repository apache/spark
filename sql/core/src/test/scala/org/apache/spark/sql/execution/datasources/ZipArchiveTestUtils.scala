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

import java.io.{ByteArrayOutputStream, File, FileOutputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.zip.CRC32

import org.apache.commons.compress.archivers.zip.{ZipArchiveEntry, ZipArchiveOutputStream}

/**
 * Zip container-writing helpers (`.zip`), independent of any read-test harness -- the zip peer of
 * [[TarArchiveTestUtils]]. [[ZipArchiveReadBase]] mixes this into [[ArchiveReadSuiteBase]] for the
 * format-agnostic suites, and standalone suites that cannot extend `ArchiveReadSuiteBase` (e.g.
 * `TextZipArchiveReadSuite`) mix it in directly, so the container logic lives in one place.
 */
trait ZipArchiveTestUtils {

  /** Zip extensions to exercise; the head is the default. */
  protected def archiveExtensions: Seq[String] = Seq("zip")

  /** Writes `entries` (name -> bytes) into the zip archive at `dest`. */
  protected def writeArchive(dest: File, entries: Seq[(String, Array[Byte])]): Unit = {
    val out = new ZipArchiveOutputStream(new FileOutputStream(dest))
    try {
      entries.foreach { case (entryName, bytes) =>
        val entry = new ZipArchiveEntry(entryName)
        entry.setSize(bytes.length.toLong)
        out.putArchiveEntry(entry)
        out.write(bytes)
        out.closeArchiveEntry()
      }
      out.finish()
    } finally out.close()
  }

  /**
   * Writes bytes that are not a readable zip archive to `dest`. They carry no central directory, so
   * `ZipFile` fails when the archive is opened (rather than silently reporting an empty archive).
   */
  protected def writeCorruptArchive(dest: File): Unit =
    Files.write(dest.toPath, "this is not a valid zip archive, just some random bytes"
      .getBytes(StandardCharsets.UTF_8))

  // Zip reads its central directory when the archive is opened, so this helper cannot construct a
  // failure that occurs only while advancing to another entry.
  protected def supportsMidAdvanceFailure: Boolean = false

  protected def writeArchiveFailingAfterFirstEntry(
      dest: File, firstEntry: (String, Array[Byte])): Unit =
    throw new UnsupportedOperationException("zip cannot force a throw while advancing to an entry")
}

object ZipArchiveTestUtils {

  /**
   * Bytes of a zip whose single STORED entry sets the encryption flag (general-purpose bit 0), so
   * `ZipFile#canReadEntryData` returns false. Assembled by hand: no writer we depend on emits an
   * encryption-flagged entry (commons-compress's `ZipArchiveOutputStream` cannot). The bytes are
   * not actually encrypted -- only the flag is set, which alone drives the read path under test.
   * ZIP is a sequence of little-endian records, each led by a 4-byte signature.
   */
  def encryptedEntryZip(name: String, body: String): Array[Byte] = {
    val nameBytes = name.getBytes(StandardCharsets.UTF_8)
    val data = body.getBytes(StandardCharsets.UTF_8)
    val crc = { val c = new CRC32(); c.update(data); c.getValue }
    val out = new ByteArrayOutputStream()
    def u16(v: Int): Unit = { out.write(v & 0xFF); out.write((v >>> 8) & 0xFF) }
    def u32(v: Long): Unit = {
      out.write((v & 0xFF).toInt); out.write(((v >>> 8) & 0xFF).toInt)
      out.write(((v >>> 16) & 0xFF).toInt); out.write(((v >>> 24) & 0xFF).toInt)
    }
    val size = data.length.toLong
    // Local file header: GP flags = 0x0001 (bit 0 = encrypted), STORED method.
    val localHeaderOffset = out.size()
    u32(0x04034b50L); u16(10); u16(0x0001); u16(0); u16(0); u16(0)
    u32(crc); u32(size); u32(size)
    u16(nameBytes.length); u16(0)
    out.write(nameBytes); out.write(data)
    // Central directory, with the same encrypted flag.
    val cdOffset = out.size()
    u32(0x02014b50L); u16(20); u16(10); u16(0x0001); u16(0); u16(0); u16(0)
    u32(crc); u32(size); u32(size)
    u16(nameBytes.length); u16(0); u16(0); u16(0); u16(0); u32(0); u32(localHeaderOffset.toLong)
    out.write(nameBytes)
    val cdSize = out.size() - cdOffset
    // End of central directory.
    u32(0x06054b50L); u16(0); u16(0); u16(1); u16(1)
    u32(cdSize.toLong); u32(cdOffset.toLong); u16(0)
    out.toByteArray
  }
}
