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

package org.apache.spark.network.shuffle;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;

import org.apache.spark.network.util.JavaUtils;
import org.junit.Assume;
import org.junit.Test;

import static org.junit.Assert.*;

public class LocalDirValidatorSuite {

  /**
   * With local-directory roots configured, validate() must reject any localDir that does not
   * canonicalize to a path under one of those roots.
   */
  private static void assertRejectsLocalDir(String[] localDirs) throws Exception {
    File root = Files.createTempDirectory("ess-local-root").toFile();
    try {
      LocalDirValidator validator = new LocalDirValidator(new String[] { root.getPath() }, false);
      assertThrows(IllegalArgumentException.class, () -> validator.validate(localDirs, "app0"));
    } finally {
      JavaUtils.deleteRecursively(root);
    }
  }

  @Test
  public void rejectsRootLocalDir() throws Exception {
    assertRejectsLocalDir(new String[] { File.separator });
  }

  @Test
  public void rejectsParentDirSegment() throws Exception {
    assertRejectsLocalDir(new String[] {
      "/tmp" + File.separator + "x" + File.separator + ".." + File.separator + ".." +
        File.separator + "etc" });
  }

  @Test
  public void rejectsNullEntry() throws Exception {
    assertRejectsLocalDir(new String[] { null });
  }

  @Test
  public void rejectsDirOutsideConfiguredRoots() throws Exception {
    assertRejectsLocalDir(new String[] { "/etc/yarn" });
  }

  @Test
  public void rejectsConfiguredRootItself() throws Exception {
    File root = Files.createTempDirectory("ess-local-root").toFile();
    try {
      LocalDirValidator validator = new LocalDirValidator(new String[] { root.getPath() }, false);
      assertThrows("validate must reject a localDir that is a configured root itself",
        IllegalArgumentException.class,
        () -> validator.validate(new String[] { root.getPath() }, "app0"));
    } finally {
      JavaUtils.deleteRecursively(root);
    }
  }

  @Test
  public void rejectsConfiguredRootBelowAnotherRoot() throws Exception {
    File outerRoot = Files.createTempDirectory("ess-local-root").toFile();
    try {
      File betweenRoots = new File(outerRoot, "a");
      File innerRoot = new File(betweenRoots, "inner");
      File ownDir = new File(innerRoot, "spark-x/executor-x/blockmgr-x");
      assertTrue("precondition: directory created", ownDir.mkdirs());
      LocalDirValidator validator = new LocalDirValidator(
        new String[] { outerRoot.getPath(), innerRoot.getPath() }, false);
      assertThrows("validate must reject a configured root even when it is below another root",
        IllegalArgumentException.class,
        () -> validator.validate(new String[] { innerRoot.getPath() }, "app0"));
      assertThrows("validate must reject a localDir that contains a configured root",
        IllegalArgumentException.class,
        () -> validator.validate(new String[] { betweenRoots.getPath() }, "app0"));
      // Must not throw.
      validator.validate(new String[] { ownDir.getPath() }, "app0");
    } finally {
      JavaUtils.deleteRecursively(outerRoot);
    }
  }

  @Test
  public void rejectsAnotherApplicationsDir() throws Exception {
    File root = Files.createTempDirectory("ess-nm-local").toFile();
    try {
      File otherAppDir = new File(root, "usercache/u/appcache/app1/blockmgr-x");
      assertTrue("precondition: directory created", otherAppDir.mkdirs());
      LocalDirValidator validator = new LocalDirValidator(new String[] { root.getPath() }, true);
      assertThrows("validate must reject a localDir scoped to a different application",
        IllegalArgumentException.class,
        () -> validator.validate(new String[] { otherAppDir.getPath() }, "app0"));
    } finally {
      JavaUtils.deleteRecursively(root);
    }
  }

  /**
   * realPath() resolves a path like getCanonicalFile(): an existing path, a path through a link
   * and a path with a missing tail, and it fails for a path that cannot be resolved.
   */
  @Test
  public void realPathResolvesLikeGetCanonicalFile() throws Exception {
    File root = Files.createTempDirectory("ess-real-path").toFile();
    try {
      File dir = new File(root, "a/b");
      assertTrue("precondition: directory created", dir.mkdirs());
      File link = new File(root, "link");
      try {
        Files.createSymbolicLink(link.toPath(), new File(root, "a").toPath());
      } catch (UnsupportedOperationException | IOException e) {
        Assume.assumeTrue("symlinks unsupported on this filesystem", false);
      }
      for (File file : new File[] { dir, new File(link, "b"), new File(link, "b/missing/x") }) {
        assertEquals(file.getCanonicalFile().toPath(), LocalDirValidator.realPath(file));
      }

      File loopA = new File(root, "loopA");
      File loopB = new File(root, "loopB");
      Files.createSymbolicLink(loopA.toPath(), loopB.toPath());
      Files.createSymbolicLink(loopB.toPath(), loopA.toPath());
      assertThrows(IOException.class, () -> LocalDirValidator.realPath(new File(loopA, "x")));
    } finally {
      JavaUtils.deleteRecursively(root);
    }
  }

  @Test
  public void acceptsContainedAppScopedDir() throws Exception {
    File root = Files.createTempDirectory("ess-nm-local").toFile();
    try {
      File ownDir = new File(root, "usercache/u/appcache/app0/blockmgr-x");
      assertTrue("precondition: directory created", ownDir.mkdirs());
      LocalDirValidator validator = new LocalDirValidator(new String[] { root.getPath() }, true);
      // Must not throw.
      validator.validate(new String[] { ownDir.getPath() }, "app0");
    } finally {
      JavaUtils.deleteRecursively(root);
    }
  }
}
