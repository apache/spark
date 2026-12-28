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

// The metabuild is an sbt plugin build, so fullResolvers puts sbtResolvers (starting with
// DefaultMavenRepository) ahead of externalResolvers. Prepend the mirrors here so plugins
// resolve from the mirror first without discarding user-configured externalResolvers.
sbtResolvers := {
  sys.env.get("MAVEN_MIRROR_URL").filter(_.nonEmpty).map("maven-mirror" at _).toSeq ++
    Seq(
      // Google Mirror of Maven Central, placed first so that it's used instead of flaky
      // Maven Central.
      // See https://storage-download.googleapis.com/maven-central/index.html for more info.
      "gcs-maven-central-mirror" at
        "https://maven-central.storage-download.googleapis.com/maven2/"
    ) ++
    sbtResolvers.value
}

addSbtPlugin("com.eed3si9n" % "sbt-assembly" % "2.3.1")

addSbtPlugin("com.github.sbt" % "sbt-eclipse" % "6.2.0")

addSbtPlugin("org.scalastyle" %% "scalastyle-sbt-plugin" % "1.0.0")

addSbtPlugin("com.typesafe" % "sbt-mima-plugin" % "1.1.4")

addSbtPlugin("com.github.sbt" % "sbt-unidoc" % "0.5.0")

addSbtPlugin("io.spray" % "sbt-revolver" % "0.10.0")

libraryDependencies += "org.ow2.asm"  % "asm" % "9.10.1"

libraryDependencies += "org.ow2.asm"  % "asm-commons" % "9.10.1"

addSbtPlugin("com.simplytyped" % "sbt-antlr4" % "0.8.3")

addSbtPlugin("com.github.sbt" % "sbt-pom-reader" % "2.5.0")

addSbtPlugin("com.github.sbt.junit" % "sbt-jupiter-interface" % "0.17.0")

addSbtPlugin("com.thesamet" % "sbt-protoc" % "1.0.7")

addSbtPlugin("com.here.platform" % "sbt-bom" % "1.0.29")

addSbtPlugin("ch.epfl.scala" % "sbt-bloop" % "2.0.17")

addSbtPlugin("com.gradle" % "sbt-develocity" % "1.4.5")
addSbtPlugin("com.gradle" % "sbt-develocity-common-custom-user-data" % "1.5.0")
