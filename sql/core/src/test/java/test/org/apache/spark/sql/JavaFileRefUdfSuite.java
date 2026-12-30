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

package test.org.apache.spark.sql;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.classic.SparkSession;
import org.apache.spark.sql.internal.SQLConf;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.FileRef;
import org.apache.spark.sql.types.FileType;
import org.apache.spark.sql.types.FileTypeMode;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.util.Utils;

/**
 * Tests of Java UDFs that read FILE values with the I/O methods of {@link FileRef} and produce
 * them with its constructors.
 */
public class JavaFileRefUdfSuite implements Serializable {
  private transient SparkSession spark;
  private transient File dir;

  @BeforeEach
  public void setUp() throws IOException {
    spark = SparkSession.builder()
      .master("local[2]")
      .appName("testing")
      .config(SQLConf.FILE_TYPE_ENABLED().key(), "true")
      .getOrCreate();
    dir = Utils.createTempDir(System.getProperty("java.io.tmpdir"), "fileref");
  }

  @AfterEach
  public void tearDown() {
    spark.stop();
    spark = null;
    Utils.deleteRecursively(dir);
  }

  // Runs `test` with the UDFs compiled, in a whole-stage generated projection, and interpreted.
  private void forEachCodegenMode(java.util.function.Consumer<String> test) {
    for (String[] mode : new String[][] {{"CODEGEN_ONLY", "true"}, {"NO_CODEGEN", "false"}}) {
      spark.conf().set(SQLConf.CODEGEN_FACTORY_MODE().key(), mode[0]);
      spark.conf().set(SQLConf.WHOLESTAGE_CODEGEN_ENABLED().key(), mode[1]);
      test.accept(mode[0]);
    }
  }

  private static String readAll(FileRef file) throws IOException {
    try (InputStream in = file.open()) {
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  @Test
  public void readWithOpenAndAsLocalFile() throws IOException {
    File file = new File(dir, "digits.txt");
    Files.writeString(file.toPath(), "0123456789");
    String uri = file.toURI().toString();
    StructType schema = new StructType().add("f", FileType.external());
    List<Row> rows = Arrays.asList(
      RowFactory.create(new FileRef(uri, null, null, null, null)),
      RowFactory.create(new FileRef(uri, 4L, 2L, null, null)));
    spark.createDataFrame(rows, schema).createOrReplaceTempView("refs");
    spark.udf().register("readOpen", (UDF1<FileRef, String>) JavaFileRefUdfSuite::readAll,
      DataTypes.StringType);
    spark.udf().register("readLocal",
      (UDF1<FileRef, String>) f -> Files.readString(f.asLocalFile().toPath()),
      DataTypes.StringType);
    forEachCodegenMode(mode -> {
      List<Row> result = spark.sql("SELECT readOpen(f), readLocal(f) FROM refs").collectAsList();
      Assertions.assertEquals(
        Arrays.asList(RowFactory.create("0123456789", "0123456789"), RowFactory.create("45", "45")),
        result);
    });
  }

  @Test
  public void writeWithFromBytesAndFromLocalFile() {
    String base = dir.toURI().toString();
    spark.udf().register("writeBytes",
      (UDF1<String, FileRef>) name ->
        FileRef.fromBytes(name.getBytes(StandardCharsets.UTF_8), base + name + ".txt"),
      new FileType(FileTypeMode.UNKNOWN));
    spark.udf().register("writeLocal", (UDF1<String, FileRef>) name -> {
      File local = Files.createTempFile("local", ".bin").toFile();
      try {
        Files.writeString(local.toPath(), "%PDF-" + name);
        return FileRef.fromLocalFile(local, base + name, null);
      } finally {
        local.delete();
      }
    }, new FileType(FileTypeMode.UNKNOWN));
    spark.udf().register("readOpen", (UDF1<FileRef, String>) JavaFileRefUdfSuite::readAll,
      DataTypes.StringType);
    forEachCodegenMode(mode -> {
      String name = mode.toLowerCase(Locale.ROOT);
      List<Row> result = spark.sql(
        "SELECT writeBytes('" + name + "'), writeLocal('" + name + "'), " +
          "readOpen(writeBytes('" + name + "-read'))").collectAsList();
      Assertions.assertEquals(1, result.size());
      Row row = result.get(0);
      Assertions.assertEquals(
        new FileRef(base + name + ".txt", null, (long) name.length(), "text/plain", null),
        row.get(0));
      Assertions.assertEquals(
        new FileRef(base + name, null, 5L + name.length(), "application/pdf", null),
        row.get(1));
      Assertions.assertEquals(name + "-read", row.getString(2));
    });
  }
}
