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

import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Optional;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.HadoopReadOptions;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;

import org.apache.spark.sql.execution.datasources.PartitionedFile;

/**
 * `ParquetFooterReader` is a util class which encapsulates the helper
 * methods of reading parquet file footer
 */
public class ParquetFooterReader {

  /**
   * Build a filter for reading footer of the input Parquet file 'split'.
   * If 'skipRowGroup' is true, this will skip reading the Parquet row group metadata.
   *
   * @param file a part (i.e. "block") of a single file that should be read
   * @param hadoopConf   hadoop configuration of file
   * @param skipRowGroup If true, skip reading row groups;
   *                     if false, read row groups according to the file split range
   */
  public static ParquetMetadataConverter.MetadataFilter buildFilter(
      Configuration hadoopConf, PartitionedFile file, boolean skipRowGroup) {
    if (skipRowGroup) {
      return ParquetMetadataConverter.SKIP_ROW_GROUPS;
    } else {
      long fileStart = file.start();
      return HadoopReadOptions.builder(hadoopConf, file.toPath())
          .withRange(fileStart, fileStart + file.length())
          .build()
          .getMetadataFilter();
    }
  }

  public static ParquetMetadata readFooter(
      HadoopInputFile inputFile,
      ParquetMetadataConverter.MetadataFilter filter) throws IOException {
    ParquetReadOptions readOptions = HadoopReadOptions
        .builder(inputFile.getConfiguration(), inputFile.getPath())
        .withMetadataFilter(filter).build();
    try (var stream = inputFile.newStream()) {
      return ParquetFileReader.readFooter(inputFile,  readOptions, stream);
    }
  }

  /**
   * Decoding Parquet files generally involves two steps:
   *  1. read and resolve the metadata (footer),
   *  2. read and decode the row groups/column chunks.
   * <p>
   * It's possible to avoid opening the file twice by resuing the SeekableInputStream.
   * When keepInputStreamOpen is true, the caller takes responsibility to close the
   * SeekableInputStream. Currently, this is only supported by parquet vectorized reader.
   *
   * @param hadoopConf hadoop configuration of file
   * @param file       a part (i.e. "block") of a single file that should be read
   * @param keepInputStreamOpen when true, keep the SeekableInputStream of file being open
   * @return if keepInputStreamOpen is true, the returned OpenedParquetFooter carries
   *         Some(SeekableInputStream), otherwise None.
   */
  public static OpenedParquetFooter openFileAndReadFooter(
      Configuration hadoopConf,
      PartitionedFile file,
      boolean keepInputStreamOpen) throws IOException {
    return openFileAndReadFooter(hadoopConf, file, keepInputStreamOpen, false);
  }

  /**
   * Like {@link #openFileAndReadFooter(Configuration, PartitionedFile, boolean)}, but when
   * `needsRowGroupIndexes` is true, the returned OpenedParquetFooter also carries the
   * {@link ParquetRowGroupIndexes} of the file. They need every row group of the footer, not only
   * those of the split, so the footer bytes are read from storage once and parsed twice: without
   * a filter for the row group indexes, and with the usual filter for the reader.
   */
  public static OpenedParquetFooter openFileAndReadFooter(
      Configuration hadoopConf,
      PartitionedFile file,
      boolean keepInputStreamOpen,
      boolean needsRowGroupIndexes) throws IOException {
    if (needsRowGroupIndexes) {
      return openFileAndReadFooterWithRowGroupIndexes(hadoopConf, file, keepInputStreamOpen);
    }
    var readOptions = HadoopReadOptions.builder(hadoopConf, file.toPath())
        // `keepInputStreamOpen` is true only when parquet vectorized reader is used
        // on the caller side, in such a case, the footer will be resued later on
        // reading row groups, so here must read row groups metadata ahead.
        // when false, the caller uses parquet-mr to read the file, only file metadata
        // is required on planning phase, and parquet-mr will read the footer again
        // on reading row groups.
        .withMetadataFilter(buildFilter(hadoopConf, file, !keepInputStreamOpen))
        .build();
    var inputFile = HadoopInputFile.fromPath(file.toPath(), hadoopConf);
    var inputStream = inputFile.newStream();
    try (var fileReader = ParquetFileReader.open(inputFile, readOptions, inputStream)) {
      var footer = fileReader.getFooter();
      if (keepInputStreamOpen) {
        fileReader.detachFileInputStream();
        return new OpenedParquetFooter(footer, inputFile, Optional.of(inputStream));
      } else {
        return new OpenedParquetFooter(footer, inputFile, Optional.empty());
      }
    }
  }

  private static OpenedParquetFooter openFileAndReadFooterWithRowGroupIndexes(
      Configuration hadoopConf,
      PartitionedFile file,
      boolean keepInputStreamOpen) throws IOException {
    var inputFile = HadoopInputFile.fromPath(file.toPath(), hadoopConf);
    var inputStream = inputFile.newStream();
    try {
      // Null if the tail is not a valid footer; Parquet then reports the error while parsing.
      InputFile footerFile = readFooterBytes(inputFile, inputStream);
      if (footerFile == null) {
        footerFile = inputFile;
      }
      ParquetMetadata fullFooter =
        readFooter(footerFile, hadoopConf, file, ParquetMetadataConverter.NO_FILTER);
      ParquetRowGroupIndexes rowGroupIndexes = ParquetRowGroupIndexes.fromFullFooter(fullFooter);
      if (keepInputStreamOpen) {
        // The vectorized reader reads the row groups of its split with this footer.
        ParquetMetadata footer =
          readFooter(footerFile, hadoopConf, file, buildFilter(hadoopConf, file, false));
        return new OpenedParquetFooter(
          footer, inputFile, Optional.of(inputStream), Optional.of(rowGroupIndexes));
      } else {
        // parquet-mr reads the footer again itself; the caller only needs its file metadata.
        inputStream.close();
        return new OpenedParquetFooter(
          fullFooter, inputFile, Optional.empty(), Optional.of(rowGroupIndexes));
      }
    } catch (Throwable t) {
      inputStream.close();
      throw t;
    }
  }

  private static ParquetMetadata readFooter(
      InputFile footerFile,
      Configuration hadoopConf,
      PartitionedFile file,
      ParquetMetadataConverter.MetadataFilter filter) throws IOException {
    ParquetReadOptions readOptions = HadoopReadOptions.builder(hadoopConf, file.toPath())
      .withMetadataFilter(filter)
      .build();
    try (var stream = footerFile.newStream()) {
      return ParquetFileReader.readFooter(footerFile, readOptions, stream);
    }
  }

  // The footer ends with its length (4 bytes, little endian) and the magic (4 bytes).
  private static final int FOOTER_LENGTH_AND_MAGIC_SIZE = 8;

  /**
   * Reads the footer bytes of `file` from `stream` and returns an in-memory file that serves them,
   * so the footer can be parsed more than once without reading it from storage again. Returns null
   * if the file is too short or the footer length is out of range.
   */
  private static InputFile readFooterBytes(InputFile file, SeekableInputStream stream)
      throws IOException {
    long fileLen = file.getLength();
    if (fileLen < 4 + FOOTER_LENGTH_AND_MAGIC_SIZE) {
      return null;
    }
    byte[] lengthAndMagic = new byte[FOOTER_LENGTH_AND_MAGIC_SIZE];
    stream.seek(fileLen - FOOTER_LENGTH_AND_MAGIC_SIZE);
    stream.readFully(lengthAndMagic);
    long footerLen =
      ByteBuffer.wrap(lengthAndMagic, 0, 4).order(ByteOrder.LITTLE_ENDIAN).getInt() & 0xFFFFFFFFL;
    long tailStart = fileLen - FOOTER_LENGTH_AND_MAGIC_SIZE - footerLen;
    // The file starts with a 4 byte magic.
    if (tailStart < 4 || footerLen + FOOTER_LENGTH_AND_MAGIC_SIZE > Integer.MAX_VALUE) {
      return null;
    }
    byte[] tail = new byte[(int) footerLen + FOOTER_LENGTH_AND_MAGIC_SIZE];
    stream.seek(tailStart);
    stream.readFully(tail, 0, (int) footerLen);
    System.arraycopy(lengthAndMagic, 0, tail, (int) footerLen, FOOTER_LENGTH_AND_MAGIC_SIZE);
    return new FooterBytesInputFile(fileLen, tailStart, tail);
  }

  /** An {@link InputFile} that holds only the tail of a file, from `tailStart` to its end. */
  private record FooterBytesInputFile(long length, long tailStart, byte[] tail)
      implements InputFile {

    @Override
    public long getLength() {
      return length;
    }

    @Override
    public SeekableInputStream newStream() {
      return new FooterBytesInputStream(this);
    }
  }

  private static final class FooterBytesInputStream extends SeekableInputStream {
    private final FooterBytesInputFile file;
    private long pos;

    FooterBytesInputStream(FooterBytesInputFile file) {
      this.file = file;
      this.pos = file.tailStart();
    }

    private int remaining() {
      return (int) (file.length() - pos);
    }

    private int offset() {
      return (int) (pos - file.tailStart());
    }

    @Override
    public long getPos() {
      return pos;
    }

    @Override
    public void seek(long newPos) throws IOException {
      if (newPos < file.tailStart() || newPos > file.length()) {
        throw new IOException("Cannot seek to " + newPos + " outside of the footer bytes [" +
          file.tailStart() + ", " + file.length() + ")");
      }
      pos = newPos;
    }

    @Override
    public int read() {
      if (remaining() <= 0) {
        return -1;
      }
      int b = file.tail()[offset()] & 0xFF;
      pos++;
      return b;
    }

    @Override
    public int read(byte[] bytes, int start, int len) {
      if (len == 0) {
        return 0;
      }
      int n = Math.min(len, remaining());
      if (n <= 0) {
        return -1;
      }
      System.arraycopy(file.tail(), offset(), bytes, start, n);
      pos += n;
      return n;
    }

    @Override
    public void readFully(byte[] bytes) throws IOException {
      readFully(bytes, 0, bytes.length);
    }

    @Override
    public void readFully(byte[] bytes, int start, int len) throws IOException {
      if (len > remaining()) {
        throw new EOFException("Reached the end of the file with " + len + " bytes left to read");
      }
      read(bytes, start, len);
    }

    @Override
    public int read(ByteBuffer buf) {
      int n = Math.min(buf.remaining(), remaining());
      if (n <= 0) {
        return buf.hasRemaining() ? -1 : 0;
      }
      buf.put(file.tail(), offset(), n);
      pos += n;
      return n;
    }

    @Override
    public void readFully(ByteBuffer buf) throws IOException {
      if (buf.remaining() > remaining()) {
        throw new EOFException(
          "Reached the end of the file with " + buf.remaining() + " bytes left to read");
      }
      read(buf);
    }
  }
}
