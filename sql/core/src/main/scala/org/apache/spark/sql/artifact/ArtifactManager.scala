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

package org.apache.spark.sql.artifact

import java.io.{File, IOException}
import java.lang.ref.Cleaner
import java.net.{URI, URL, URLClassLoader}
import java.nio.file.{CopyOption, Files, Path, Paths, StandardCopyOption}
import java.util.concurrent.{ConcurrentHashMap, CopyOnWriteArrayList}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters._
import scala.reflect.ClassTag

import org.apache.commons.io.FilenameUtils
import org.apache.hadoop.fs.{LocalFileSystem, Path => FSPath}

import org.apache.spark.{JobArtifactSet, JobArtifactState, SparkContext, SparkEnv, SparkException, SparkRuntimeException, SparkUnsupportedOperationException}
import org.apache.spark.internal.{Logging, LogKeys}
import org.apache.spark.internal.config.{ConfigReader, CONNECT_SCALA_UDF_STUB_PREFIXES, EXECUTOR_USER_CLASS_PATH_FIRST, JAR_IVY_CONNECT_TIMEOUT, JAR_IVY_READ_TIMEOUT, JAR_IVY_REPO_PATH, JAR_IVY_SETTING_PATH, SparkConfigProvider}
import org.apache.spark.sql.Artifact
import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.datasources.v2.ffi.NativeDataSourcePackage
import org.apache.spark.sql.internal.{SQLConf, StaticSQLConf}
import org.apache.spark.sql.util.ArtifactUtils
import org.apache.spark.storage.{BlockManager, CacheId, StorageLevel}
import org.apache.spark.util.{ChildFirstURLClassLoader, RuntimeDependencyResolver, ShutdownHookManager, StubClassLoader, Utils}
import org.apache.spark.util.RuntimeDependencyResolver.{AllowRequestedRepositories, RepositoryPolicy}

/**
 * This class handles the storage of artifacts as well as preparing the artifacts for use.
 *
 * Artifacts belonging to different SparkSessions are isolated from each other with the help of the
 * `sessionUUID`.
 *
 * Jars and classfile artifacts are stored under "jars", "classes" and "pyfiles" sub-directories
 * respectively while other types of artifacts are stored under the root directory for that
 * particular SparkSession.
 *
 * @param session The object used to hold the Spark Connect session state.
 */
class ArtifactManager(session: SparkSession) extends AutoCloseable with Logging {
  import ArtifactManager._

  // The base directory where all artifacts are stored.
  protected def artifactRootPath: Path = artifactRootDirectory

  private[artifact] lazy val artifactRootURI: String = SparkEnv
    .get
    .rpcEnv
    .fileServer
    .addDirectoryIfAbsent(ARTIFACT_DIRECTORY_PREFIX, artifactRootPath.toFile)

  // The base directory/URI where all artifacts are stored for this `sessionUUID`.
  protected[artifact] val (artifactPath, artifactURI): (Path, String) =
    (ArtifactUtils.concatenatePaths(artifactRootPath, session.sessionUUID),
      s"$artifactRootURI/${session.sessionUUID}")

  private val ivyCachePath = artifactPath.resolve(".ivy-cache")

  private def ivyConfigReader: ConfigReader =
    new ConfigReader(new SparkConfigProvider(session.conf.getAllAsJava))

  private lazy val runtimeDependencyResolver = {
    val ivyPath = Files.createDirectories(ivyCachePath).toString
    new RuntimeDependencyResolver(
      ivySettingsPath = JAR_IVY_SETTING_PATH.readFrom(ivyConfigReader),
      ivyPath = Some(ivyPath),
      localIvyPath = session.conf.getAll.get(JAR_IVY_REPO_PATH.key))
  }

  private[sql] lazy val ivyConnectTimeoutMs: Int =
    JAR_IVY_CONNECT_TIMEOUT.readFrom(ivyConfigReader).toInt

  private[sql] lazy val ivyReadTimeoutMs: Int =
    JAR_IVY_READ_TIMEOUT.readFrom(ivyConfigReader).toInt

  // The base directory/URI where all class file artifacts are stored for this `sessionUUID`.
  protected[artifact] val (classDir, replClassURI): (Path, String) =
    (ArtifactUtils.concatenatePaths(artifactPath, "classes"), s"$artifactURI/classes/")

  private lazy val alwaysApplyClassLoader =
    session.conf.get(SQLConf.ARTIFACTS_SESSION_ISOLATION_ALWAYS_APPLY_CLASSLOADER.key).toBoolean

  private lazy val sessionIsolated =
    session.conf.get(SQLConf.ARTIFACTS_SESSION_ISOLATION_ENABLED.key).toBoolean

  protected[sql] def state: JobArtifactState =
    if (!sessionIsolated) {
      null
    } else if (alwaysApplyClassLoader || Files.isDirectory(classDir)) {
      JobArtifactState(session.sessionUUID, Some(replClassURI))
    } else {
      JobArtifactState(session.sessionUUID, None)
    }

  /**
   * Whether any artifact has been added to this artifact manager. We use this to determine whether
   * we should apply the classloader to the session, see `withClassLoaderIfNeeded`.
   */
  protected val sessionArtifactAdded = new AtomicBoolean(false)

  @volatile
  protected var cachedClassLoader: Option[ClassLoader] = None

  private def withClassLoaderIfNeeded[T](f: => T): T = {
    val log = s" classloader for session ${session.sessionUUID} because " +
      s"alwaysApplyClassLoader=$alwaysApplyClassLoader, " +
      s"sessionArtifactAdded=${sessionArtifactAdded.get()}."
    if (alwaysApplyClassLoader || sessionArtifactAdded.get()) {
      logDebug(s"Applying $log")
      Utils.withContextClassLoader(classloader) {
        f
      }
    } else {
      logDebug(s"Not applying $log")
      f
    }
  }

  def withResources[T](f: => T): T = withClassLoaderIfNeeded {
    JobArtifactSet.withActiveJobArtifactState(state) {
      f
    }
  }

  private val hashToCachedIdMap = new ConcurrentHashMap[String, RefCountedCacheId]
  protected val jarsList = new CopyOnWriteArrayList[Path]
  protected val pythonIncludeList = new CopyOnWriteArrayList[String]
  protected val sparkContextRelativePaths =
    new CopyOnWriteArrayList[(SparkContextResourceType.ResourceType, Path, Option[String])]

  /**
   * Get the URLs of all jar artifacts.
   */
  def getAddedJars: Seq[URL] = jarsList
    .asScala
    .map(ArtifactUtils.concatenatePaths(artifactPath, _))
    .map(_.toUri.toURL)
    .toSeq

  /**
   * Get the py-file names added to this SparkSession.
   *
   * @return
   */
  def getPythonIncludes: Seq[String] = pythonIncludeList.asScala.toSeq

  /**
   * Returns the native data source packages added to this session, as the local files of the
   * driver, and the UUID under which the executors store them, if the session is isolated.
   */
  private[sql] def getNativeDataSourcePackages: (Seq[File], Option[String]) = {
    val packages = sparkContextRelativePaths.asScala.collect {
      case (SparkContextResourceType.FILE, path, _) if isNativeDataSourcePackage(path) =>
        artifactPath.resolve(path).toFile
    }.toSeq
    (packages, Option(state).map(_.uuid))
  }

  /** Whether Spark checks an artifact at the given path as a native data source package. */
  private def isCheckedPackage(path: Path): Boolean = {
    isNativeDataSourcePackage(normalizePath(path)) &&
      session.conf.get(StaticSQLConf.NATIVE_DATA_SOURCE_ENABLED)
  }

  /** Whether an artifact at the given normalized path is a native data source package. */
  private def isNativeDataSourcePackage(path: Path): Boolean = {
    path.startsWith(s"files${File.separator}") &&
      path.toString.endsWith(Artifact.NATIVE_DATA_SOURCE_PACKAGE_EXTENSION)
  }

  /** Returns whether a file with the given name was added to this session as a file artifact. */
  private[sql] def hasFileArtifact(fileName: String): Boolean = {
    val path = Paths.get("files", fileName)
    sparkContextRelativePaths.asScala.exists {
      case (SparkContextResourceType.FILE, relativePath, _) => relativePath == path
      case _ => false
    }
  }

  protected[sql] def getCachedBlockId(hash: String): Option[CacheId] = {
    Option(hashToCachedIdMap.get(hash)).map(_.id)
  }

  private def transferFile(
      source: Path,
      target: Path,
      allowOverwrite: Boolean = false,
      deleteSource: Boolean = true): Unit = {
    def execute(s: Path, t: Path, opt: CopyOption*): Path =
      if (deleteSource) Files.move(s, t, opt: _*) else Files.copy(s, t, opt: _*)

    Files.createDirectories(target.getParent)
    if (allowOverwrite) {
      execute(source, target, StandardCopyOption.REPLACE_EXISTING)
    } else {
      execute(source, target)
    }
  }

  private def normalizePath(path: Path): Path = {
    // Convert the path to a string with the current system's separator
    val normalizedPathString = path.toString
      .replace('/', File.separatorChar)
      .replace('\\', File.separatorChar)
    // Convert the normalized string back to a Path object
    Paths.get(normalizedPathString).normalize()
  }

  /**
   * Returns true if an artifact with the same content is at `target` already, which makes
   * adding it idempotent, and fails with ARTIFACT_ALREADY_EXISTS if another file is there: an
   * artifact is not overwritten.
   */
  private def artifactAlreadyAdded(
      normalizedRemoteRelativePath: Path,
      serverLocalStagingPath: Path,
      target: Path): Boolean = {
    if (Files.exists(target)) {
      if (Utils.contentEquals(target.toFile, serverLocalStagingPath.toFile)) {
        return true
      }
      throw artifactAlreadyExistsError(normalizedRemoteRelativePath)
    }
    false
  }

  private def artifactAlreadyExistsError(normalizedRemoteRelativePath: Path): Throwable = {
    new SparkRuntimeException(
      "ARTIFACT_ALREADY_EXISTS",
      Map("normalizedRemoteRelativePath" -> normalizedRemoteRelativePath.toString)
    )
  }

  /**
   * Transfers a native data source package to `target` if Spark can use it, see
   * [[NativeDataSourcePackage.checkAdded]], so that it never is at the path of an artifact
   * otherwise. Returns false if the session has the same file already, and fails with
   * ARTIFACT_ALREADY_EXISTS if it has another one, as artifactAlreadyAdded does, or with the error
   * of the check. The file is compared with the artifact first, so that adding the same file again
   * neither copies nor checks it. A file of the user is then copied to a temporary directory,
   * outside of the artifacts, which the file server serves and a clone of the session copies, and
   * the copy is checked and then moved, so that the session gets the bytes that are checked. The
   * errors of the check name the file of the user, or the artifact if Spark staged the file for
   * it, such as for a Spark Connect client.
   */
  private def addNativeDataSourcePackage(
      normalizedRemoteRelativePath: Path,
      serverLocalStagingPath: Path,
      target: Path,
      deleteStagedFile: Boolean,
      sourceName: Option[String]): Boolean = {
    // Returns true if the same file was added already, and fails with ARTIFACT_ALREADY_EXISTS if
    // another one was, as artifactAlreadyAdded does.
    def alreadyAdded(source: Path): Boolean = {
      // Utils.contentEquals fails for a directory, which cannot be the same as a package anyway,
      // so a directory with the name of an artifact, or an artifact that is a directory, such
      // as files/x.sparkpkg after files/x.sparkpkg/y was added, fails as an existing artifact.
      if (Files.exists(target) && (Files.isDirectory(source) || Files.isDirectory(target))) {
        throw artifactAlreadyExistsError(normalizedRemoteRelativePath)
      }
      artifactAlreadyAdded(normalizedRemoteRelativePath, source, target)
    }
    // ARTIFACT_ALREADY_EXISTS comes before the check, which is then not needed for the same file.
    if (alreadyAdded(serverLocalStagingPath)) {
      return false
    }
    val copyDir = if (deleteStagedFile) None else Some(Utils.createTempDir())
    Utils.tryWithSafeFinally {
      val staged = copyDir.map { dir =>
        // Fails as for the other artifacts if the file does not exist or cannot be read.
        val copy = dir.toPath.resolve(normalizedRemoteRelativePath.getFileName)
        Files.copy(serverLocalStagingPath, copy)
        // The copy keeps the permissions of the file, or on Windows its read-only attribute.
        // Since Java 25, File.delete does not delete a read-only file on Windows, so neither the
        // copy of a rejected package nor the artifact, moved from the copy, could be deleted.
        copy.toFile.setWritable(true)
        copy
      }.getOrElse(serverLocalStagingPath)
      NativeDataSourcePackage.checkAdded(
        staged.toFile, sourceName.getOrElse(normalizedRemoteRelativePath.toString))
      // Again right before the transfer, in case another add of the same artifact ran meanwhile.
      if (alreadyAdded(staged)) {
        false
      } else {
        transferFile(staged, target, deleteSource = true)
        true
      }
    } {
      copyDir.foreach(deleteTemporaryDirectory)
    }
  }

  /**
   * Deletes a temporary directory of an add without throwing, so that neither a failure nor an
   * interrupt, which Utils.deleteRecursively rethrows, replaces the result or the error of the
   * add: the artifact may already be at its path. The interrupt status is kept.
   */
  private def deleteTemporaryDirectory(dir: File): Unit = {
    Utils.deleteQuietly(dir)
    if (dir.exists()) {
      logWarning(log"Failed to delete the temporary directory ${MDC(LogKeys.PATH, dir)}.")
    } else {
      ShutdownHookManager.removeShutdownDeleteDir(dir)
    }
  }

  /**
   * Add and prepare a staged artifact (i.e an artifact that has been rebuilt locally from bytes
   * over the wire) for use. `addLocalArtifacts` calls it for the artifacts that it adds, except for
   * a local native data source package that Spark checks, while
   * `spark.sql.dataSource.native.enabled` is true, which it adds through a private overload, so
   * that the errors of its check name the file of the user.
   *
   * @param remoteRelativePath
   * @param serverLocalStagingPath
   * @param fragment
   * @param deleteStagedFile
   */
  def addArtifact(
      remoteRelativePath: Path,
      serverLocalStagingPath: Path,
      fragment: Option[String],
      deleteStagedFile: Boolean = true
  ): Unit = {
    addArtifact(remoteRelativePath, serverLocalStagingPath, fragment, deleteStagedFile, None)
  }

  /**
   * Adds an artifact, as [[addArtifact]] above. `sourceName` is the name of the file that the
   * user added, if `serverLocalStagingPath` is that file, which the errors of the check of a
   * native data source package then give instead of the artifact, rather than a file in which
   * Spark staged the artifact.
   */
  private def addArtifact(
      remoteRelativePath: Path,
      serverLocalStagingPath: Path,
      fragment: Option[String],
      deleteStagedFile: Boolean,
      sourceName: Option[String]
  ): Unit = JobArtifactSet.withActiveJobArtifactState(state) {
    require(!remoteRelativePath.isAbsolute)
    val normalizedRemoteRelativePath = normalizePath(remoteRelativePath)
    if (normalizedRemoteRelativePath.startsWith(s"cache${File.separator}")) {
      val tmpFile = serverLocalStagingPath.toFile
      Utils.tryWithSafeFinallyAndFailureCallbacks {
        val hash = normalizedRemoteRelativePath.toString.stripPrefix(s"cache${File.separator}")
        val blockManager = session.sparkContext.env.blockManager
        val blockId = CacheId(
          sessionUUID = session.sessionUUID,
          hash = hash)
        // If the exact same block (same CacheId) already exists, skip re-adding.
        // This prevents incorrectly removing the existing block from BlockManager.
        // Note: We only skip if the CacheId matches - if it's a different session's block
        // (e.g., after clone), we should replace it.
        val existingBlock = hashToCachedIdMap.get(hash)
        if (existingBlock == null || existingBlock.id != blockId) {
          val storageLevel = StorageLevel.fromString(
            session.conf.get(SQLConf.ARTIFACT_MANAGER_CACHE_STORAGE_LEVEL))
          val updater = blockManager.TempFileBasedBlockStoreUpdater(
            blockId = blockId,
            level = storageLevel,
            classTag = implicitly[ClassTag[Array[Byte]]],
            tmpFile = tmpFile,
            blockSize = tmpFile.length(),
            tellMaster = false)
          updater.save()
          hashToCachedIdMap.put(blockId.hash, new RefCountedCacheId(blockId))
          if (existingBlock != null) {
            // Release the old block - this is a legitimate replacement (different CacheId,
            // e.g., after session clone). The old block will be removed when its ref count
            // reaches zero.
            existingBlock.release(blockManager)
          }
        } else {
          logWarning(log"Cache artifact with hash ${MDC(LogKeys.ARTIFACT_ID, hash)} already " +
            log"exists in this session, skipping.")
        }
      }(finallyBlock = { tmpFile.delete() })
    } else if (normalizedRemoteRelativePath.startsWith(s"classes${File.separator}")) {
      // Move class files to the right directory.
      val target = ArtifactUtils.concatenatePaths(
        classDir,
        normalizedRemoteRelativePath.toString.stripPrefix(s"classes${File.separator}"))
      // Allow overwriting class files to capture updates to classes.
      // This is required because the client currently sends all the class files in each class file
      // transfer.
      transferFile(
        serverLocalStagingPath,
        target,
        allowOverwrite = true,
        deleteSource = deleteStagedFile)
      sessionArtifactAdded.set(true)
      cachedClassLoader = None
    } else {
      val target = ArtifactUtils.concatenatePaths(artifactPath, normalizedRemoteRelativePath)
      if (isCheckedPackage(normalizedRemoteRelativePath)) {
        // Fails if another file is the artifact, or if Spark cannot use the package.
        if (!addNativeDataSourcePackage(normalizedRemoteRelativePath, serverLocalStagingPath,
            target, deleteStagedFile, sourceName)) {
          return
        }
      } else {
        // Disallow overwriting with modified version: fails if another file is the artifact.
        if (artifactAlreadyAdded(normalizedRemoteRelativePath, serverLocalStagingPath, target)) {
          return
        }
        transferFile(serverLocalStagingPath, target, deleteSource = deleteStagedFile)
      }

      // This URI is for Spark file server that starts with "spark://".
      val uri = s"$artifactURI/${Utils.encodeRelativeUnixPathToURIRawPath(
          FilenameUtils.separatorsToUnix(normalizedRemoteRelativePath.toString))}"

      if (normalizedRemoteRelativePath.startsWith(s"jars${File.separator}")) {
        session.sparkContext.addJar(uri)
        sparkContextRelativePaths.add(
          (SparkContextResourceType.JAR, normalizedRemoteRelativePath, fragment))
        jarsList.add(normalizedRemoteRelativePath)
        sessionArtifactAdded.set(true)
        cachedClassLoader = None
      } else if (normalizedRemoteRelativePath.startsWith(s"pyfiles${File.separator}")) {
        session.sparkContext.addFile(uri)
        sparkContextRelativePaths.add(
          (SparkContextResourceType.FILE, normalizedRemoteRelativePath, fragment))
        val stringRemotePath = normalizedRemoteRelativePath.toString
        if (stringRemotePath.endsWith(".zip") || stringRemotePath.endsWith(
            ".egg") || stringRemotePath.endsWith(".jar")) {
          pythonIncludeList.add(target.getFileName.toString)
        }
      } else if (normalizedRemoteRelativePath.startsWith(s"archives${File.separator}")) {
        val canonicalUri =
          fragment.map(Utils.getUriBuilder(new URI(uri)).fragment).getOrElse(new URI(uri))
        session.sparkContext.addArchive(canonicalUri.toString)
        sparkContextRelativePaths.add(
          (SparkContextResourceType.ARCHIVE, normalizedRemoteRelativePath, fragment))
      } else if (normalizedRemoteRelativePath.startsWith(s"files${File.separator}")) {
        session.sparkContext.addFile(uri)
        sparkContextRelativePaths.add(
          (SparkContextResourceType.FILE, normalizedRemoteRelativePath, fragment))
      }
    }
  }

  /**
   * Add locally-stored artifacts to the session. These artifacts are from a user-provided
   * permanent path which are accessible by the driver directly.
   *
   * Different from the [[addArtifact]] method, this method will not delete staged artifacts since
   * they are from a permanent location.
   */
  private[sql] def addLocalArtifacts(artifacts: Seq[Artifact]): Unit = {
    val failedArtifactExceptions = ListBuffer[SparkRuntimeException]()

    artifacts.foreach { artifact =>
      try {
        artifact.storage match {
          case d: Artifact.LocalFile if isCheckedPackage(artifact.path) =>
            // The errors of its check name the file of the user.
            addArtifact(
              artifact.path,
              d.path,
              fragment = None,
              deleteStagedFile = false,
              sourceName = Some(d.path.toString))
          case d: Artifact.LocalFile =>
            addArtifact(
              artifact.path,
              d.path,
              fragment = None,
              deleteStagedFile = false)
          case d: Artifact.InMemory =>
            val tempDir = Utils.createTempDir().toPath
            val tempFile = tempDir.resolve(artifact.path.getFileName)
            val outStream = Files.newOutputStream(tempFile)
            Utils.tryWithSafeFinallyAndFailureCallbacks {
              d.stream.transferTo(outStream)
              addArtifact(artifact.path, tempFile, fragment = None)
            }(finallyBlock = {
              // addArtifact moves the file only when it adds the artifact, so delete what is left.
              Utils.tryWithSafeFinally(outStream.close())(deleteTemporaryDirectory(tempDir.toFile))
            })
          case _ =>
            throw SparkException.internalError(s"Unsupported artifact storage: ${artifact.storage}")
        }
      } catch {
        case e: SparkRuntimeException if ArtifactManager.isRejectedArtifact(e) =>
          failedArtifactExceptions += e
      }
    }

    if (failedArtifactExceptions.nonEmpty) {
      throw ArtifactUtils.mergeExceptionsWithSuppressed(failedArtifactExceptions.toSeq)
    }
  }

  private[sql] def resolveArtifacts(
      uri: URI,
      repositoryPolicy: RepositoryPolicy = AllowRequestedRepositories,
      connectTimeoutMs: Int = ivyConnectTimeoutMs,
      readTimeoutMs: Int = ivyReadTimeoutMs,
      isCancelled: () => Boolean = () => false): Seq[Artifact] = {
    uri.getScheme match {
      case "ivy" =>
        runtimeDependencyResolver
          .resolve(uri, connectTimeoutMs, readTimeoutMs, repositoryPolicy, isCancelled)
          .map(path => Artifact.newJarArtifact(path.getFileName, new Artifact.LocalFile(path)))
      case _ => Artifact.parseArtifacts(uri)
    }
  }

  def classloader: ClassLoader = synchronized {
    cachedClassLoader.getOrElse {
      val loader = buildClassLoader
      cachedClassLoader = Some(loader)
      loader
    }
  }

  /**
   * Returns a [[ClassLoader]] for session-specific jar/class file resources.
   */
  private def buildClassLoader: ClassLoader = {
    val urls = (getAddedJars :+ classDir.toUri.toURL).toArray
    val prefixes = SparkEnv.get.conf.get(CONNECT_SCALA_UDF_STUB_PREFIXES)
    val userClasspathFirst = SparkEnv.get.conf.get(EXECUTOR_USER_CLASS_PATH_FIRST)
    val fallbackClassLoader = session.sharedState.jarClassLoader
    val loader = if (prefixes.nonEmpty) {
      // Two things you need to know about classloader for all of this to make sense:
      // 1. A classloader needs to be able to fully define a class.
      // 2. Classes are loaded lazily. Only when a class is used the classes it references are
      //    loaded.
      // This makes stubbing a bit more complicated then you'd expect. We cannot put the stubbing
      // classloader as a fallback at the end of the loading process, because then classes that
      // have been found in one of the parent classloaders and that contain a reference to a
      // missing, to-be-stubbed missing class will still fail with classloading errors later on.
      // The way we currently fix this is by making the stubbing class loader the last classloader
      // it delegates to.
      if (userClasspathFirst) {
        // USER -> SYSTEM -> STUB
        new ChildFirstURLClassLoader(urls, StubClassLoader(fallbackClassLoader, prefixes))
      } else {
        // SYSTEM -> USER -> STUB
        new ChildFirstURLClassLoader(urls, StubClassLoader(null, prefixes), fallbackClassLoader)
      }
    } else {
      if (userClasspathFirst) {
        new ChildFirstURLClassLoader(urls, fallbackClassLoader)
      } else {
        new URLClassLoader(urls, fallbackClassLoader)
      }
    }

    logDebug(s"Using class loader: $loader, containing urls: $urls")
    loader
  }

  private def copyArtifacts(targetPath: Path): Unit = {
    Files.createDirectories(targetPath)
    Utils.tryWithResource(Files.newDirectoryStream(artifactPath)) { entries =>
      // The Ivy cache is session-local scratch data. A cloned session recreates it lazily.
      entries.asScala.filterNot(_ == ivyCachePath).foreach { source =>
        val target = targetPath.resolve(source.getFileName)
        if (Files.isDirectory(source)) {
          Utils.copyDirectory(source.toFile, target.toFile)
        } else {
          Utils.copyFile(source.toFile, target.toFile)
        }
      }
    }
  }

  private[sql] def clone(newSession: SparkSession): ArtifactManager = {
    val sparkContext = session.sparkContext
    val newArtifactManager = new ArtifactManager(newSession)
    if (artifactPath.toFile.exists()) {
      copyArtifacts(newArtifactManager.artifactPath)
    }

    // Share cached blocks with the cloned session by copying the references and incrementing
    // their reference counts. Both the original and cloned ArtifactManager will reference the
    // same underlying cached data blocks. When either session releases a block, only the ref-count
    // decreases.
    // The block is removed from memory only when the ref-count reaches zero.
    hashToCachedIdMap.forEach { (hash: String, refCountedCacheId: RefCountedCacheId) =>
      try {
        refCountedCacheId.acquire()  // Increment ref-count to prevent premature cleanup
        newArtifactManager.hashToCachedIdMap.put(hash, refCountedCacheId)
      } catch {
        case e: SparkRuntimeException if e.getCondition == "BLOCK_ALREADY_RELEASED" =>
          // The parent session was closed or this block was released during cloning.
          // This indicates a race condition - we cannot safely complete the clone operation.
          // With the ref-counting optimization, cloning is fast and this should be rare.
          throw new SparkRuntimeException(
            "INTERNAL_ERROR",
            Map("message" -> (s"Cannot clone ArtifactManager: cached block with hash $hash " +
              s"was already released. The parent session may have been closed during cloning.")),
            e)
      }
    }

    // Re-register resources to SparkContext
    JobArtifactSet.withActiveJobArtifactState(newArtifactManager.state) {
      sparkContextRelativePaths.forEach { case (resourceType, relativePath, fragment) =>
        val uri = s"${newArtifactManager.artifactURI}/${
          Utils.encodeRelativeUnixPathToURIRawPath(
            FilenameUtils.separatorsToUnix(relativePath.toString))
        }"
        resourceType match {
          case SparkContextResourceType.JAR =>
            sparkContext.addJar(uri)
          case SparkContextResourceType.FILE =>
            sparkContext.addFile(uri)
          case SparkContextResourceType.ARCHIVE =>
            val canonicalUri =
              fragment.map(Utils.getUriBuilder(new URI(uri)).fragment).getOrElse(new URI(uri))
            sparkContext.addArchive(canonicalUri.toString)
          case _ =>
            throw SparkException.internalError(s"Unsupported resource type: $resourceType")
        }
      }
    }

    newArtifactManager.jarsList.addAll(jarsList)
    newArtifactManager.pythonIncludeList.addAll(pythonIncludeList)
    newArtifactManager.sparkContextRelativePaths.addAll(sparkContextRelativePaths)
    newArtifactManager
  }

  private val cleanUpStateForGlobalResources = ArtifactStateForCleanup(
    session.sessionUUID,
    session.sparkContext,
    state,
    artifactPath)
  // Ensure that no reference to `this` is captured/help by the cleanup lambda
  private def getCleanable: Cleaner.Cleanable = cleaner.register(
    this, new StateCleanupRunner(cleanUpStateForGlobalResources)
  )
  private var cleanable = getCleanable

  /**
   * Cleans up all resources specific to this `session`.
   */
  private def cleanUpResources(): Unit = {
    logDebug(
      s"Cleaning up resources for session with sessionUUID ${session.sessionUUID}")

    // Clean up global resources via the Cleaner process.
    // Note that this will only be run once per instance.
    cleanable.clean()

    // Clean-up cached blocks.
    val blockManager = session.sparkContext.env.blockManager
    hashToCachedIdMap.values().forEach { refCountedCacheId =>
      refCountedCacheId.release(blockManager)
    }
    hashToCachedIdMap.clear()

    // Clean up internal trackers
    jarsList.clear()
    pythonIncludeList.clear()
    sparkContextRelativePaths.clear()

    // Close and remove cached classloader
    cachedClassLoader.foreach {
      case urlClassLoader: URLClassLoader =>
        try {
          urlClassLoader.close()
          logDebug(log"Closed URLClassLoader for session " +
            log"${MDC(LogKeys.SESSION_ID, session.sessionUUID)}")
        } catch {
          case e: IOException =>
            logWarning(log"Failed to close URLClassLoader for session " +
              log"${MDC(LogKeys.SESSION_ID, session.sessionUUID)}", e)
        }
      case _ =>
    }
    cachedClassLoader = None
  }

  override def close(): Unit = {
    cleanUpResources()
  }

  private[sql] def cleanUpResourcesForTesting(): Unit = {
    cleanUpResources()
    // Tests reuse the same instance so we need to re-register the cleanable otherwise, it is run
    // only once per instance.
    cleanable = getCleanable
  }

  def uploadArtifactToFs(
      remoteRelativePath: Path,
      serverLocalStagingPath: Path): Unit = {
    val normalizedRemoteRelativePath = normalizePath(remoteRelativePath)
    val hadoopConf = session.sparkContext.hadoopConfiguration
    assert(
      normalizedRemoteRelativePath.startsWith(
        ArtifactManager.forwardToFSPrefix + File.separator))
    val destFSPath = new FSPath(
      Paths
        .get(File.separator)
        .resolve(normalizedRemoteRelativePath.subpath(1, normalizedRemoteRelativePath.getNameCount))
        .toString)
    val localPath = serverLocalStagingPath
    val fs = destFSPath.getFileSystem(hadoopConf)
    if (fs.isInstanceOf[LocalFileSystem]) {
      val allowDestLocalConf = session.sessionState.conf.getConf(
        StaticSQLConf.ARTIFACT_COPY_FROM_LOCAL_TO_FS_ALLOW_DEST_LOCAL)

      if (!allowDestLocalConf) {
        // To avoid security issue, by default,
        // we don't support uploading file to local file system
        // destination path, otherwise user is able to overwrite arbitrary file
        // on spark driver node.
        // We can temporarily allow the behavior by setting spark config
        // `spark.sql.artifact.copyFromLocalToFs.allowDestLocal`
        // to `true` when starting spark driver, we should only enable it for testing
        // purpose. It is a static conf, so it cannot be set from a session.
        throw new SparkUnsupportedOperationException("_LEGACY_ERROR_TEMP_3161")
      }
    }
    fs.copyFromLocalFile(false, true, new FSPath(localPath.toString), destFSPath)
  }
}

object ArtifactManager extends Logging {

  val forwardToFSPrefix = "forward_to_fs"

  val ARTIFACT_DIRECTORY_PREFIX = "artifacts"

  private[artifact] lazy val artifactRootDirectory =
    Utils.createTempDir(namePrefix = ARTIFACT_DIRECTORY_PREFIX).toPath

  private[artifact] object SparkContextResourceType extends Enumeration {
    type ResourceType = Value
    val JAR, FILE, ARCHIVE = Value
  }

  /**
   * Whether an error of adding an artifact only rejects that artifact, so that the call that adds
   * several artifacts adds the others, and then reports all such errors.
   */
  private[sql] def isRejectedArtifact(e: SparkRuntimeException): Boolean = {
    e.getCondition == "ARTIFACT_ALREADY_EXISTS" ||
      Option(e.getCondition).exists(_.startsWith("INVALID_NATIVE_DATA_SOURCE_PACKAGE."))
  }

  private class StateCleanupRunner(cleanupState: ArtifactStateForCleanup) extends Runnable {
    override def run(): Unit = {
      ArtifactManager.cleanUpGlobalResources(cleanupState)
    }
  }

  // Shared cleaner instance
  private val cleaner: Cleaner = Cleaner.create()

  /**
   * Helper method to clean up global resources (i.e. resources associated with the calling
   * instance but held externally in sparkContext, blockManager, disk etc.)
   */
  private def cleanUpGlobalResources(cleanupState: ArtifactStateForCleanup): Unit = {
    // Clean up added files
    val (sparkSessionUUID, sparkContext, state, artifactPath) = (
      cleanupState.sparkSessionUUID,
      cleanupState.sparkContext,
      cleanupState.jobArtifactState,
      cleanupState.artifactPath)
    val fileServer = SparkEnv.get.rpcEnv.fileServer
    if (state != null) {
      val shouldUpdateEnv = sparkContext.addedFiles.contains(state.uuid) ||
        sparkContext.addedArchives.contains(state.uuid) ||
        sparkContext.addedJars.contains(state.uuid)
      if (shouldUpdateEnv) {
        sparkContext.addedFiles.remove(state.uuid).foreach(_.keys.foreach(fileServer.removeFile))
        sparkContext.addedArchives.remove(state.uuid).foreach(_.keys.foreach(fileServer.removeFile))
        sparkContext.addedJars.remove(state.uuid).foreach(_.keys.foreach(fileServer.removeJar))
        sparkContext.postEnvironmentUpdate()
      }
    }

    // Stop the driver's Python workers of the session (SPARK-61998). With artifact isolation,
    // the session UUID is also the UUID of its artifact state. Without it, only worker logging
    // gives the session factories of its own.
    // TODO: SessionHolder.close() runs this before it stops the session's pipelines and
    // executions, so a Python worker that a still-running execution or pipeline batch flow of
    // the session creates afterwards starts a factory that this release does not stop, or
    // cancels a stop that it requested. Release the session's Python workers again once its
    // last execution and pipeline flow have ended.
    Option(SparkEnv.get).foreach { env =>
      Utils.tryLogNonFatalError(env.releasePythonWorkers(sparkSessionUUID))
    }

    // Forget the native data source packages read from the artifacts folder
    Utils.tryLogNonFatalError(NativeDataSourcePackage.forgetPackagesIn(artifactPath.toFile))

    // Clean up artifacts folder
    try {
      Utils.deleteRecursively(artifactPath.toFile)
    } catch {
      case e: IOException =>
        logWarning(log"Failed to delete directory ${MDC(LogKeys.PATH, artifactPath.toFile)}: " +
          log"${MDC(LogKeys.EXCEPTION, e.getMessage)}", e)
    }
  }
}

private[artifact] case class ArtifactStateForCleanup(
  sparkSessionUUID: String,
  sparkContext: SparkContext,
  jobArtifactState: JobArtifactState,
  artifactPath: Path)

private class RefCountedCacheId(val id: CacheId) {
  private val rc = new AtomicInteger(1)

  def acquire(): Unit = updateRc(1)

  def release(blockManager: BlockManager): Unit = {
    val newRc = updateRc(-1)
    if (newRc == 0) {
      blockManager.removeBlock(id)
    }
  }

  private def updateRc(delta: Int): Int = {
    rc.updateAndGet { currentRc: Int =>
      if (currentRc == 0) {
        throw new SparkRuntimeException(
          "BLOCK_ALREADY_RELEASED",
          Map("blockId" -> id.toString)
        )
      }
      currentRc + delta
    }
  }
}
