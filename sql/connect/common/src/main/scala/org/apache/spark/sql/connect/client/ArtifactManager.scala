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
package org.apache.spark.sql.connect.client

import java.io.InputStream
import java.net.URI
import java.nio.file.{Files, Path, Paths}
import java.util.Arrays
import java.util.concurrent.CopyOnWriteArrayList
import java.util.zip.{CheckedInputStream, CRC32}

import scala.collection.mutable
import scala.concurrent.Promise
import scala.concurrent.duration.Duration
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.google.protobuf.ByteString
import io.grpc.StatusRuntimeException
import io.grpc.stub.StreamObserver

import org.apache.spark.SparkException
import org.apache.spark.connect.proto
import org.apache.spark.connect.proto.AddArtifactsResponse
import org.apache.spark.connect.proto.AddArtifactsResponse.ArtifactSummary
import org.apache.spark.network.util.JavaUtils.sha256Hex
import org.apache.spark.sql.Artifact
import org.apache.spark.sql.Artifact.{newCacheArtifact, newIvyArtifacts}
import org.apache.spark.util.{MavenUtils, SparkFileUtils, SparkStringUtils, SparkThreadUtils}

/**
 * The Artifact Manager is responsible for handling and transferring artifacts from the local
 * client to the server (local/remote).
 * @param clientConfig
 *   The configuration of the client that the artifact manager operates in.
 * @param sessionId
 *   An unique identifier of the session which the artifact manager belongs to.
 * @param bstub
 *   A blocking stub to the server.
 * @param stub
 *   An async stub to the server.
 */
class ArtifactManager(
    clientConfig: SparkConnectClient.Configuration,
    sessionId: String,
    bstub: CustomSparkConnectBlockingStub,
    stub: CustomSparkConnectStub) {
  // Using the midpoint recommendation of 32KiB for chunk size as specified in
  // https://github.com/grpc/grpc.github.io/issues/371.
  private val CHUNK_SIZE: Int = 32 * 1024

  private[this] val classFinders = new CopyOnWriteArrayList[ClassFinder]
  private[this] val stubState = stub.stubState

  // The server-side session id that this client has observed, if any. Sending it lets the server
  // reject a request from a client whose session was closed instead of creating a new session.
  private def observedServerSideSessionId: Option[String] =
    stubState.responseValidator.getServerSideSessionId

  private sealed trait ArtifactEntry {
    def size: Long
  }
  private case class UploadedArtifact(artifact: Artifact) extends ArtifactEntry {
    override def size: Long = artifact.size
  }
  private case class MavenDependency(uri: URI) extends ArtifactEntry {
    override lazy val size: Long = proto.AddArtifactsRequest.ArtifactEntry
      .newBuilder()
      .setMavenDependency(
        proto.AddArtifactsRequest.MavenDependency.newBuilder().setUri(uri.toString))
      .build()
      .getSerializedSize
      .toLong
  }

  /**
   * Register a [[ClassFinder]] for dynamically generated classes.
   */
  def registerClassFinder(finder: ClassFinder): Unit = classFinders.add(finder)

  /**
   * Add a single artifact to the session.
   *
   * Currently only local files with extensions .jar and .class are supported.
   */
  def addArtifact(path: String): Unit = {
    addArtifact(SparkFileUtils.resolveURI(path))
  }

  private def parseArtifacts(uri: URI, ivySettingsPath: Option[String]): Seq[Artifact] = {
    // Currently only local files with extensions .jar and .class are supported.
    uri.getScheme match {
      case "file" =>
        val path = Paths.get(uri)
        val artifact = Artifact.newArtifactFromExtension(
          path.getFileName.toString,
          path.getFileName,
          new Artifact.LocalFile(path))
        Seq[Artifact](artifact)

      case "ivy" =>
        newIvyArtifacts(uri, ivySettingsPath)

      case other =>
        throw new UnsupportedOperationException(s"Unsupported scheme: $other")
    }
  }

  private def hasRequestedRepositories(uri: URI): Boolean = {
    val (_, _, repositories) = MavenUtils.parseQueryParams(uri)
    repositories.split(",").exists(_.trim.nonEmpty)
  }

  private[client] def isServerSideMavenCandidate(uri: URI): Boolean =
    uri.getScheme == "ivy" && !hasRequestedRepositories(uri)

  /**
   * Add a single artifact to the session.
   *
   * Currently it supports local files with extensions .jar and .class and Apache Ivy URIs
   */
  def addArtifact(uri: URI): Unit =
    addArtifact(uri, serverSideMavenArtifacts = false, ivySettingsPath = None)

  private[client] def addArtifact(
      uri: URI,
      serverSideMavenArtifacts: Boolean,
      ivySettingsPath: Option[String]): Unit =
    addArtifacts(Seq(uri), serverSideMavenArtifacts, ivySettingsPath)

  /**
   * Add a single in-memory artifact to the session while preserving the directory structure
   * specified by `target` under the session's working directory of that particular file
   * extension.
   *
   * Supported target file extensions are .jar and .class.
   *
   * ==Example==
   * {{{
   *  addArtifact(bytesBar, "foo/bar.class")
   *  addArtifact(bytesFlat, "flat.class")
   *  // Directory structure of the session's working directory for class files would look like:
   *  // ${WORKING_DIR_FOR_CLASS_FILES}/flat.class
   *  // ${WORKING_DIR_FOR_CLASS_FILES}/foo/bar.class
   * }}}
   */
  def addArtifact(bytes: Array[Byte], target: String): Unit = {
    val targetPath = Paths.get(target)
    val artifact = Artifact.newArtifactFromExtension(
      targetPath.getFileName.toString,
      targetPath,
      new Artifact.InMemory(bytes))
    addArtifacts(artifact :: Nil)
  }

  /**
   * Add a single artifact to the session while preserving the directory structure specified by
   * `target` under the session's working directory of that particular file extension.
   *
   * Supported target file extensions are .jar and .class.
   *
   * ==Example==
   * {{{
   *  addArtifact("/Users/dummyUser/files/foo/bar.class", "foo/bar.class")
   *  addArtifact("/Users/dummyUser/files/flat.class", "flat.class")
   *  // Directory structure of the session's working directory for class files would look like:
   *  // ${WORKING_DIR_FOR_CLASS_FILES}/flat.class
   *  // ${WORKING_DIR_FOR_CLASS_FILES}/foo/bar.class
   * }}}
   */
  def addArtifact(source: String, target: String): Unit = {
    val targetPath = Paths.get(target)
    val artifact = Artifact.newArtifactFromExtension(
      targetPath.getFileName.toString,
      targetPath,
      new Artifact.LocalFile(Paths.get(source)))
    addArtifacts(artifact :: Nil)
  }

  /**
   * Add multiple artifacts to the session.
   *
   * Currently it supports local files with extensions .jar and .class and Apache Ivy URIs
   */
  def addArtifacts(uris: Seq[URI]): Unit =
    addArtifacts(uris, serverSideMavenArtifacts = false, ivySettingsPath = None)

  private[client] def addArtifacts(uris: Seq[URI], serverSideMavenArtifacts: Boolean): Unit =
    addArtifacts(uris, serverSideMavenArtifacts, ivySettingsPath = None)

  private[client] def addArtifacts(
      uris: Seq[URI],
      serverSideMavenArtifacts: Boolean,
      ivySettingsPath: Option[String]): Unit = {
    if (serverSideMavenArtifacts) {
      val entries = uris.flatMap { uri =>
        uri.getScheme match {
          // Resolve explicit repositories on the client so arbitrary repositories are never
          // accessed from the server.
          case "ivy" if !hasRequestedRepositories(uri) => MavenDependency(uri) :: Nil
          case _ => parseArtifacts(uri, ivySettingsPath).map(UploadedArtifact)
        }
      }
      addArtifactEntries(entries, useOrderedEntries = true)
    } else {
      addArtifacts(uris.flatMap(uri => parseArtifacts(uri, ivySettingsPath)))
    }
  }

  private[client] def isCachedArtifact(hash: String): Boolean = {
    val artifactName = s"${Artifact.CACHE_PREFIX}/$hash"
    val request = proto.ArtifactStatusesRequest
      .newBuilder()
      .setUserContext(clientConfig.userContext)
      .setClientType(clientConfig.userAgent)
      .setSessionId(sessionId)
      .addAllNames(Arrays.asList(artifactName))
    observedServerSideSessionId.foreach(request.setClientObservedServerSideSessionId)
    val response = bstub.artifactStatus(request.build())
    if (SparkStringUtils.isNotEmpty(response.getSessionId) &&
      response.getSessionId != sessionId) {
      // In older versions of the Spark cluster, the session ID is not set in the response.
      // Ignore this check to keep compatibility.
      throw new IllegalStateException(
        s"Session ID mismatch: $sessionId != ${response.getSessionId}")
    }
    val statuses = response.getStatusesMap
    if (statuses.containsKey(artifactName)) {
      statuses.get(artifactName).getExists
    } else false
  }

  /**
   * Batch check which artifacts are already cached on the server. Returns a Set of hashes that
   * are already cached.
   */
  private[client] def getCachedArtifacts(hashes: Seq[String]): Set[String] = {
    if (hashes.isEmpty) {
      return Set.empty
    }

    val artifactNames = hashes.map(hash => s"${Artifact.CACHE_PREFIX}/$hash")
    val request = proto.ArtifactStatusesRequest
      .newBuilder()
      .setUserContext(clientConfig.userContext)
      .setClientType(clientConfig.userAgent)
      .setSessionId(sessionId)
      .addAllNames(artifactNames.asJava)
    observedServerSideSessionId.foreach(request.setClientObservedServerSideSessionId)

    val response = bstub.artifactStatus(request.build())
    if (SparkStringUtils.isNotEmpty(response.getSessionId) &&
      response.getSessionId != sessionId) {
      throw new IllegalStateException(
        s"Session ID mismatch: $sessionId != ${response.getSessionId}")
    }

    val statuses = response.getStatusesMap
    hashes.filter { hash =>
      val artifactName = s"${Artifact.CACHE_PREFIX}/$hash"
      statuses.containsKey(artifactName) && statuses.get(artifactName).getExists
    }.toSet
  }

  /**
   * Cache the give blob at the session.
   */
  def cacheArtifact(blob: Array[Byte]): String = {
    val hash = sha256Hex(blob)
    if (!isCachedArtifact(hash)) {
      addArtifacts(newCacheArtifact(hash, new Artifact.InMemory(blob)) :: Nil)
    }
    hash
  }

  /**
   * Cache the given blobs at the session.
   *
   * This method batches artifact status checks and uploads to minimize RPC overhead. Returns the
   * list of hashes corresponding to the input blobs.
   */
  def cacheArtifacts(blobs: Array[Array[Byte]]): Seq[String] = {
    // Compute hashes for all blobs upfront
    val hashes = blobs.map(sha256Hex).toSeq
    val uniqueHashes = hashes.distinct

    // Batch check which artifacts are already cached
    val cachedHashes = getCachedArtifacts(uniqueHashes)

    // Collect unique artifacts that need to be uploaded
    val seenHashes = scala.collection.mutable.Set[String]()
    val uniqueBlobsToUpload = scala.collection.mutable.ListBuffer[Artifact]()
    for ((blob, hash) <- blobs.zip(hashes)) {
      if (!cachedHashes.contains(hash) && !seenHashes.contains(hash)) {
        uniqueBlobsToUpload += newCacheArtifact(hash, new Artifact.InMemory(blob))
        seenHashes.add(hash)
      }
    }

    // Batch upload all missing artifacts in a single RPC call
    if (uniqueBlobsToUpload.nonEmpty) {
      addArtifacts(uniqueBlobsToUpload.toList)
    }

    hashes
  }

  /**
   * Upload all class file artifacts from the local REPL(s) to the server.
   *
   * The registered [[ClassFinder]]s are traversed to retrieve the class file artifacts.
   */
  private[client] def uploadAllClassFileArtifacts(): Unit = {
    addArtifacts(classFinders.asScala.flatMap(_.findClasses()))
  }

  private[sql] def addClassDir(base: Path): Unit = {
    if (!Files.isDirectory(base)) {
      return
    }
    val builder = Seq.newBuilder[Artifact]
    val stream = Files.walk(base)
    try {
      stream.forEach { path =>
        if (Files.isRegularFile(path) && path.toString.endsWith(".class")) {
          builder += Artifact.newClassArtifact(
            base.relativize(path),
            new Artifact.LocalFile(path))
        }
      }
    } finally {
      stream.close()
    }
    addArtifacts(builder.result())
  }

  /**
   * Add a number of artifacts to the session.
   */
  private[client] def addArtifacts(artifacts: Iterable[Artifact]): Unit = {
    addArtifactEntries(artifacts.map(UploadedArtifact), useOrderedEntries = false)
  }

  private def addArtifactEntries(
      entries: Iterable[ArtifactEntry],
      useOrderedEntries: Boolean): Unit = {
    if (entries.isEmpty) {
      return
    }

    try {
      stubState.retryHandler.retry {
        addArtifactsImpl(entries, useOrderedEntries)
      }
    } catch {
      case ex: StatusRuntimeException =>
        throw new SparkException(ex.toString, ex.getCause)
    }
  }

  private def addArtifactsImpl(
      entries: Iterable[ArtifactEntry],
      useOrderedEntries: Boolean): Unit = {
    val promise = Promise[Seq[ArtifactSummary]]()
    val responseHandler = new StreamObserver[proto.AddArtifactsResponse] {
      private val summaries = mutable.Buffer.empty[ArtifactSummary]
      override def onNext(v: AddArtifactsResponse): Unit = {
        if (SparkStringUtils.isNotEmpty(v.getSessionId) && v.getSessionId != sessionId) {
          // In older versions of the Spark cluster, the session ID is not set in the response.
          // Ignore this check to keep compatibility.
          throw new IllegalStateException(s"Session ID mismatch: $sessionId != ${v.getSessionId}")
        }
        v.getArtifactsList.forEach { summary =>
          summaries += summary
        }
      }
      override def onError(throwable: Throwable): Unit = {
        stubState.responseValidator.invalidateSessionOnError(throwable)
        promise.failure(throwable)
      }
      override def onCompleted(): Unit = {
        promise.success(summaries.toSeq)
      }
    }
    val stream = stub.addArtifacts(responseHandler)
    val currentBatch = mutable.Buffer.empty[ArtifactEntry]
    var currentBatchSize = 0L

    def addToBatch(dep: ArtifactEntry): Unit = {
      currentBatch += dep
      currentBatchSize += dep.size
    }

    def writeBatch(): Unit = {
      addBatchedArtifacts(currentBatch.toSeq, stream, useOrderedEntries)
      currentBatch.clear()
      currentBatchSize = 0
    }

    entries.iterator.foreach {
      case UploadedArtifact(artifact) if artifact.size > CHUNK_SIZE =>
        // Payload can either be a batch OR a single chunked artifact. Write batch if non-empty
        // before chunking current artifact.
        if (currentBatch.nonEmpty) {
          writeBatch()
        }
        addChunkedArtifact(artifact, stream)
      case entry =>
        if (currentBatch.nonEmpty && currentBatchSize + entry.size > CHUNK_SIZE) {
          writeBatch()
        }
        addToBatch(entry)
    }
    if (currentBatch.nonEmpty) {
      writeBatch()
    }
    stream.onCompleted()
    // Don't convert to SparkException yet for the sake of retrying.
    // retryPolicies are designed around underlying grpc StatusRuntimeException's.
    // Convert to sparkException only if retrying fails.
    SparkThreadUtils.awaitResultNoSparkExceptionConversion(promise.future, Duration.Inf)
    // TODO(SPARK-42658): Handle responses containing CRC failures.
  }

  /**
   * Add a batch of artifacts to the stream. All the artifacts in this call are packaged into a
   * single [[proto.AddArtifactsRequest]].
   */
  private def addBatchedArtifacts(
      entries: Seq[ArtifactEntry],
      stream: StreamObserver[proto.AddArtifactsRequest],
      useOrderedEntries: Boolean): Unit = {
    val builder = proto.AddArtifactsRequest
      .newBuilder()
      .setUserContext(clientConfig.userContext)
      .setClientType(clientConfig.userAgent)
      .setSessionId(sessionId)
    observedServerSideSessionId.foreach(builder.setClientObservedServerSideSessionId)
    entries.foreach {
      case UploadedArtifact(artifact) =>
        val in = new CheckedInputStream(artifact.storage.stream, new CRC32)
        try {
          val data = proto.AddArtifactsRequest.ArtifactChunk
            .newBuilder()
            .setData(ByteString.readFrom(in))
            .setCrc(in.getChecksum.getValue)
          val uploaded = proto.AddArtifactsRequest.SingleChunkArtifact
            .newBuilder()
            .setName(artifact.path.toString)
            .setData(data)
          if (useOrderedEntries) {
            builder.getBatchBuilder.addEntriesBuilder().setArtifact(uploaded)
          } else {
            builder.getBatchBuilder.addArtifacts(uploaded)
          }
          ()
        } catch {
          case NonFatal(e) =>
            stream.onError(e)
            throw e
        } finally {
          in.close()
        }
      case MavenDependency(uri) =>
        require(useOrderedEntries)
        builder.getBatchBuilder
          .addEntriesBuilder()
          .getMavenDependencyBuilder
          .setUri(uri.toString)
        ()
    }
    stream.onNext(builder.build())
  }

  /**
   * Read data from an [[InputStream]] in pieces of `chunkSize` bytes and convert to
   * protobuf-compatible [[ByteString]].
   * @param in
   * @return
   */
  private def readNextChunk(in: InputStream): ByteString = {
    val buf = new Array[Byte](CHUNK_SIZE)
    var bytesRead = 0
    var count = 0
    while (count != -1 && bytesRead < CHUNK_SIZE) {
      count = in.read(buf, bytesRead, CHUNK_SIZE - bytesRead)
      if (count != -1) {
        bytesRead += count
      }
    }
    if (bytesRead == 0) ByteString.empty()
    else ByteString.copyFrom(buf, 0, bytesRead)
  }

  /**
   * Add a artifact in chunks to the stream. The artifact's data is spread out over multiple
   * [[proto.AddArtifactsRequest requests]].
   */
  private def addChunkedArtifact(
      artifact: Artifact,
      stream: StreamObserver[proto.AddArtifactsRequest]): Unit = {
    val builder = proto.AddArtifactsRequest
      .newBuilder()
      .setUserContext(clientConfig.userContext)
      .setClientType(clientConfig.userAgent)
      .setSessionId(sessionId)
    observedServerSideSessionId.foreach(builder.setClientObservedServerSideSessionId)

    val in = new CheckedInputStream(artifact.storage.stream, new CRC32)
    try {
      // First RPC contains the `BeginChunkedArtifact` payload (`begin_chunk`).
      // Subsequent RPCs contains the `ArtifactChunk` payload (`chunk`).
      val artifactChunkBuilder = proto.AddArtifactsRequest.ArtifactChunk.newBuilder()
      var dataChunk = readNextChunk(in)
      // Integer division that rounds up to the nearest whole number.
      def getNumChunks(size: Long): Long = (size + (CHUNK_SIZE - 1)) / CHUNK_SIZE

      builder.getBeginChunkBuilder
        .setName(artifact.path.toString)
        .setTotalBytes(artifact.size)
        .setNumChunks(getNumChunks(artifact.size))
        .setInitialChunk(
          artifactChunkBuilder
            .setData(dataChunk)
            .setCrc(in.getChecksum.getValue))
      stream.onNext(builder.build())
      in.getChecksum.reset()
      builder.clearBeginChunk()

      dataChunk = readNextChunk(in)
      // Consume stream in chunks until there is no data left to read.
      while (!dataChunk.isEmpty) {
        artifactChunkBuilder.setData(dataChunk).setCrc(in.getChecksum.getValue)
        builder.setChunk(artifactChunkBuilder.build())
        stream.onNext(builder.build())
        in.getChecksum.reset()
        builder.clearChunk()
        dataChunk = readNextChunk(in)
      }
    } catch {
      case NonFatal(e) =>
        stream.onError(e)
        throw e
    } finally {
      in.close()
    }
  }
}
