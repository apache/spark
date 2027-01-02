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

package org.apache.spark.scheduler

import java.io.{EOFException, InputStream, InputStreamReader, IOException}
import java.nio.{ByteBuffer, CharBuffer}
import java.nio.charset.{CharsetDecoder, CoderResult, CodingErrorAction, StandardCharsets}

import scala.annotation.tailrec

import com.fasterxml.jackson.core.{JsonParseException, JsonProcessingException}
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException

import org.apache.spark.SparkConf
import org.apache.spark.internal.{Logging, MessageWithContext}
import org.apache.spark.internal.LogKeys._
import org.apache.spark.internal.config.History
import org.apache.spark.scheduler.ReplayListenerBus._
import org.apache.spark.util.JsonProtocol

/**
 * A SparkListenerBus that can be used to replay events from serialized event data.
 *
 * @param maxLineLength Maximum UTF-8 byte length of a single event log line, excluding its line
 *                      ending. Longer lines are drained, skipped and logged, bounding the
 *                      memory replay can use when an event log is corrupt or unexpectedly large.
 *                      Values at or below zero or above MAX_LINE_LENGTH use MAX_LINE_LENGTH
 *                      (512 MiB).
 */
private[spark] class ReplayListenerBus(
    maxLineLength: Int = ReplayListenerBus.DEFAULT_MAX_LINE_LENGTH)
  extends SparkListenerBus with Logging {

  def this() = this(ReplayListenerBus.DEFAULT_MAX_LINE_LENGTH)

  private[scheduler] val effectiveMaxLineLength =
    ReplayListenerBus.normalizeMaxLineLength(maxLineLength)

  private var skippedLines = 0L

  /**
   * Number of over-long lines skipped so far by replay calls on an [[InputStream]]. The
   * `Iterator[String]` overload does not apply the limit, so it never updates this count.
   */
  private[spark] def numSkippedLines: Long = skippedLines

  /**
   * Replay each event in the order maintained in the given stream. The stream is expected to
   * contain one JSON-encoded SparkListenerEvent per line.
   *
   * This method can be called multiple times, but the listener behavior is undefined after any
   * error is thrown by this method.
   *
   * @param logData Stream containing event log data.
   * @param sourceName Filename (or other source identifier) from whence @logData is being read
   * @param maybeTruncated Indicate whether log file might be truncated (some abnormal situations
   *        encountered, log file might not finished writing) or not
   * @param eventsFilter Filter function to select JSON event strings in the log data stream that
   *        should be parsed and replayed. When not specified, all event strings in the log data
   *        are parsed and replayed.
   * @return whether it succeeds to replay the log file entirely without error including
   *         HaltReplayException. false otherwise.
   */
  def replay(
      logData: InputStream,
      sourceName: String,
      maybeTruncated: Boolean = false,
      eventsFilter: ReplayEventsFilter = SELECT_ALL_FILTER): Boolean = {
    replayFromOffset(logData, sourceName, 0L, maybeTruncated, eventsFilter)
  }

  /**
   * Variant of [[replay()]] for a stream positioned at the start of a line that begins at
   * `startOffset` bytes into the (uncompressed) source. A positive `startOffset` is added to
   * the diagnostics so that the reported line numbers, which count from the start of the
   * stream, can be located in the source.
   */
  private[spark] def replayFromOffset(
      logData: InputStream,
      sourceName: String,
      startOffset: Long,
      maybeTruncated: Boolean,
      eventsFilter: ReplayEventsFilter): Boolean = {
    val lines = boundedLines(logData, sourceName, startOffset, maybeTruncated)
    replayEntries(lines, sourceName, startOffset, maybeTruncated, eventsFilter)
  }

  /**
   * Reads '\n'-terminated lines and retains their original zero-based indices. The limit
   * measures UTF-8 content bytes, excluding the line ending, rather than JVM heap usage.
   * The character buffer is bounded by the limit plus one possible trailing CR. An over-long
   * line is drained and skipped with a warning instead of being turned into a String.
   */
  private def boundedLines(
      logData: InputStream,
      sourceName: String,
      startOffset: Long,
      maybeTruncated: Boolean): Iterator[(String, Int)] = {
    // Fail on malformed input like Source.getLines() does instead of replacing it. A log that
    // may be truncated can end in the middle of a code point, which leaves its last line
    // incomplete like any other truncation.
    val decoder = if (maybeTruncated) new TruncatedTailDecoder else strictUtf8Decoder()
    // Read decoded characters in bulk and scan them for '\n', instead of calling read() per
    // character on a BufferedReader, which takes a lock on every call.
    val reader = new InputStreamReader(logData, decoder)
    new Iterator[(String, Int)] {
      private val chars = new Array[Char](8192)
      private var pos = 0
      private var len = 0
      private var nextLine: (String, Int) = _
      private var lineIndex = 0
      private var lineFetched = false
      private var warned = false

      /** Makes at least one unread character available; returns false at EOF. */
      private def fill(): Boolean = {
        while (pos == len && len != -1) {
          len = reader.read(chars)
          pos = 0
        }
        len != -1
      }

      override def hasNext: Boolean = {
        if (!lineFetched) {
          nextLine = fetchLine()
          lineFetched = true
        }
        nextLine != null
      }

      override def next(): (String, Int) = {
        if (!hasNext) {
          throw new NoSuchElementException("No more lines")
        }
        val line = nextLine
        nextLine = null
        lineFetched = false
        line
      }

      @tailrec private def fetchLine(): (String, Int) = {
        val buffer = new BoundedLineBuffer(effectiveMaxLineLength)
        if (!fill()) {
          null
        } else {
          val index = lineIndex
          lineIndex += 1
          var endOfLine = false
          while (!endOfLine && fill()) {
            val i = buffer.appendUntilNewline(chars, pos, len)
            endOfLine = i < len
            pos = if (endOfLine) i + 1 else i
          }
          val maybeLine = buffer.result()
          if (maybeLine.isEmpty) {
            if (!warned) {
              logWarning(log"Skipped event log lines longer than " +
                log"${MDC(MAX_SIZE, effectiveMaxLineLength)} bytes in " +
                log"${MDC(FILE_NAME, sourceName)}; first skipped line: " +
                log"${MDC(LINE_NUM, index + 1)}" + lineOrigin(startOffset))
              warned = true
            }
            skippedLines += 1
            logDebug(s"Skipped event log line ${index + 1} in $sourceName" +
              lineOrigin(startOffset).message)
            fetchLine()
          } else {
            (maybeLine.get, index)
          }
        }
      }
    }
  }

  /**
   * Overloaded variant of [[replay()]] which accepts an iterator of lines instead of an
   * [[InputStream]]. Exposed for use by custom ApplicationHistoryProvider implementations.
   */
  def replay(
      lines: Iterator[String],
      sourceName: String,
      maybeTruncated: Boolean,
      eventsFilter: ReplayEventsFilter): Boolean = {
    replayEntries(lines.zipWithIndex, sourceName, 0L, maybeTruncated, eventsFilter)
  }

  private def replayEntries(
      lines: Iterator[(String, Int)],
      sourceName: String,
      startOffset: Long,
      maybeTruncated: Boolean,
      eventsFilter: ReplayEventsFilter): Boolean = {
    var currentLine: String = null
    var lineNumber: Int = 0
    val unrecognizedEvents = new scala.collection.mutable.HashSet[String]
    val unrecognizedProperties = new scala.collection.mutable.HashSet[String]

    try {
      val lineEntries = lines.filter { case (line, _) => eventsFilter(line) }

      while (lineEntries.hasNext) {
        try {
          val entry = lineEntries.next()

          currentLine = entry._1
          lineNumber = entry._2 + 1

          postToAll(JsonProtocol.sparkEventFromJson(currentLine))
        } catch {
          case e: ClassNotFoundException =>
            // Ignore unknown events, parse through the event log file.
            // To avoid spamming, warnings are only displayed once for each unknown event.
            if (!unrecognizedEvents.contains(e.getMessage)) {
              logWarning(log"Drop unrecognized event: ${MDC(ERROR, e.getMessage)}")
              unrecognizedEvents.add(e.getMessage)
            }
            logDebug(s"Drop incompatible event log: $currentLine")
          case e: UnrecognizedPropertyException =>
            // Ignore unrecognized properties, parse through the event log file.
            // To avoid spamming, warnings are only displayed once for each unrecognized property.
            if (!unrecognizedProperties.contains(e.getMessage)) {
              logWarning(log"Drop unrecognized property: ${MDC(ERROR, e.getMessage)}")
              unrecognizedProperties.add(e.getMessage)
            }
            logDebug(s"Drop incompatible event log: $currentLine")
          case jpe: JsonParseException =>
            // We can only ignore exception from last line of the file that might be truncated
            // the last entry may not be the very last line in the event log, but we treat it
            // as such in a best effort to replay the given input
            if (!maybeTruncated || lineEntries.hasNext) {
              throw jpe
            } else {
              logWarning(log"Got JsonParseException from log file ${MDC(FILE_NAME, sourceName)}" +
                log" at line ${MDC(LINE_NUM, lineNumber)}" + lineOrigin(startOffset) +
                log", the file might not have finished writing cleanly.")
            }
        }
      }
      true
    } catch {
      case e: HaltReplayException =>
        // Just stop replay.
        false
      case _: EOFException if maybeTruncated => false
      case jpe: JsonProcessingException =>
        logError(log"Exception parsing Spark event log: ${MDC(PATH, sourceName)} " +
          log"at line ${MDC(LINE_NUM, lineNumber)}" + lineOrigin(startOffset))
        throw jpe
      case ioe: IOException =>
        throw ioe
      case e: Exception =>
        logError(log"Exception parsing Spark event log: ${MDC(PATH, sourceName)}", e)
        val prefix = Option(currentLine).map(_.take(1024)).orNull
        val length = Option(currentLine).fold(0)(_.length)
        logError(log"Malformed line #${MDC(LINE_NUM, lineNumber)}" + lineOrigin(startOffset) +
          log": ${MDC(LINE, prefix)} " +
          log"(line length: ${MDC(SIZE, length)} characters; showing at most 1024)\n")
        false
    }
  }

  /** Describes where line numbers start when the replay does not start at the source start. */
  private def lineOrigin(startOffset: Long): MessageWithContext = {
    if (startOffset > 0) {
      log" (lines counted from uncompressed byte offset ${MDC(OFFSET, startOffset)})"
    } else {
      log""
    }
  }

  override protected def isIgnorableException(e: Throwable): Boolean = {
    e.isInstanceOf[HaltReplayException]
  }

}

/**
 * Exception that can be thrown by listeners to halt replay. This is handled by ReplayListenerBus
 * only, and will cause errors if thrown when using other bus implementations.
 */
private[spark] class HaltReplayException extends RuntimeException

private[spark] object ReplayListenerBus {

  /** Default UTF-8 content limit shared with the history server configuration. */
  val DEFAULT_MAX_LINE_LENGTH: Int = History.EVENT_LOG_MAX_LINE_LENGTH.defaultValue.get.toInt

  // Bound StringBuilder growth so UTF-16 inflation stays below the JVM array-size limit.
  val MAX_LINE_LENGTH: Int = History.EVENT_LOG_MAX_LINE_LENGTH_LIMIT

  /** Resolves the byte limit, using 512 MiB for non-positive or larger values. */
  def maxLineLength(conf: SparkConf): Int = {
    normalizeMaxLineLength(conf.get(History.EVENT_LOG_MAX_LINE_LENGTH))
  }

  private def normalizeMaxLineLength(configured: Long): Int = {
    if (configured <= 0 || configured > MAX_LINE_LENGTH) MAX_LINE_LENGTH else configured.toInt
  }

  type ReplayEventsFilter = (String) => Boolean

  // utility filter that selects all event logs during replay
  val SELECT_ALL_FILTER: ReplayEventsFilter = { (eventString: String) => true }

  private def strictUtf8Decoder(): CharsetDecoder = StandardCharsets.UTF_8.newDecoder()
    .onMalformedInput(CodingErrorAction.REPORT)
    .onUnmappableCharacter(CodingErrorAction.REPORT)

  /**
   * A strict UTF-8 decoder that drops an incomplete sequence at the end of the input and reports
   * malformed input anywhere else.
   */
  private class TruncatedTailDecoder
    extends CharsetDecoder(StandardCharsets.UTF_8, 1.0f, 1.0f) {

    private val utf8 = strictUtf8Decoder()

    // `decodeLoop` leaves only an incomplete trailing sequence unread, and `decode` applies this
    // action to it only at the end of the input.
    onMalformedInput(CodingErrorAction.IGNORE)

    override protected def decodeLoop(in: ByteBuffer, out: CharBuffer): CoderResult = {
      val result = utf8.decode(in, out, false)
      if (result.isError) {
        result.throwException()
      }
      result
    }

    override protected def implReset(): Unit = utf8.reset()
  }

  /** Accumulates a bounded prefix of one decoded line, allowing a possible trailing CR. */
  private[scheduler] class BoundedLineBuffer(maxLineLength: Int) {
    private val buffer = new java.lang.StringBuilder()
    private var byteLength = 0L
    private val bufferLimit = maxLineLength.toLong + 1

    def length: Int = buffer.length()

    def capacity: Int = buffer.capacity()

    /**
     * Appends `chars` from `start` up to the first '\n' before `end`, and returns the index of
     * that '\n', or `end` if there is none. The line ending is found and the UTF-8 length is
     * counted in a single pass. Once the line exceeds the allowance, its retained prefix is
     * released and the rest of the line is only scanned for '\n'.
     */
    def appendUntilNewline(chars: Array[Char], start: Int, end: Int): Int = {
      var i = start
      // Reserve one extra byte for a possible CR in the line ending.
      while (i < end && chars(i) != '\n' && byteLength <= bufferLimit) {
        byteLength += utf8Width(chars(i))
        i += 1
      }
      if (byteLength <= bufferLimit) {
        buffer.append(chars, start, i - start)
      } else {
        release()
        while (i < end && chars(i) != '\n') {
          i += 1
        }
      }
      i
    }

    // The strict decoder emits valid surrogate pairs: count two bytes per half.
    private def utf8Width(c: Char): Int = {
      if (c < 0x80) 1 else if (c < 0x800 || Character.isSurrogate(c)) 2 else 3
    }

    // The line will be skipped; release the retained prefix while draining.
    private def release(): Unit = {
      if (buffer.capacity() > 0) {
        buffer.setLength(0)
        buffer.trimToSize()
      }
    }

    def result(): Option[String] = {
      val trailingCR = length > 0 && buffer.charAt(length - 1) == '\r'
      val contentLength = byteLength - (if (trailingCR) 1 else 0)
      if (contentLength > maxLineLength) {
        None
      } else if (trailingCR) {
        Some(buffer.substring(0, length - 1))
      } else {
        Some(buffer.toString)
      }
    }
  }

}
