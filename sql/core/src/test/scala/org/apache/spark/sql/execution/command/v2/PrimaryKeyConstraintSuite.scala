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
package org.apache.spark.sql.execution.command.v2

import org.apache.spark.SparkRuntimeException
import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.connector.catalog.{BufferedRows, CatalogV2Util, Identifier, InMemoryTable, TableCatalog}
import org.apache.spark.sql.execution.command.DDLCommandTestUtils
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.tags.DataSourceV2Test
import org.apache.spark.unsafe.types.UTF8String

@DataSourceV2Test
class PrimaryKeyConstraintSuite extends QueryTest with CommandSuiteBase with DDLCommandTestUtils {
  override protected def command: String = "PRIMARY KEY CONSTRAINT"

  private val validConstraintCharacteristics = Seq(
    ("", "NOT ENFORCED NORELY"),
    ("NOT ENFORCED", "NOT ENFORCED NORELY"),
    ("NOT ENFORCED NORELY", "NOT ENFORCED NORELY"),
    ("NORELY NOT ENFORCED", "NOT ENFORCED NORELY"),
    ("NORELY", "NOT ENFORCED NORELY"),
    ("RELY", "NOT ENFORCED RELY")
  )

  test("Add primary key constraint") {
    validConstraintCharacteristics.foreach { case (characteristic, expectedDDL) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id bigint, data string) $defaultUsing")
        assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)

        sql(s"ALTER TABLE $t ADD CONSTRAINT pk1 PRIMARY KEY (id) $characteristic")
        val table = loadTable(nonPartitionCatalog, "ns", "tbl")
        assert(table.constraints.length == 1)
        val constraint = table.constraints.head
        assert(constraint.name() == "pk1")
        assert(constraint.toDDL == s"CONSTRAINT pk1 PRIMARY KEY (id) $expectedDDL")
      }
    }
  }

  test("Create table with primary key constraint") {
    validConstraintCharacteristics.foreach { case (characteristic, expectedDDL) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        val constraintStr = s"CONSTRAINT pk1 PRIMARY KEY (id) $characteristic"
        sql(s"CREATE TABLE $t (id bigint, data string, $constraintStr) $defaultUsing")
        val table = loadTable(nonPartitionCatalog, "ns", "tbl")
        assert(table.constraints.length == 1)
        val constraint = table.constraints.head
        assert(constraint.name() == "pk1")
        assert(constraint.toDDL == s"CONSTRAINT pk1 PRIMARY KEY (id) $expectedDDL")
      }
    }
  }

  test("Replace table with primary key constraint") {
    validConstraintCharacteristics.foreach { case (characteristic, expectedDDL) =>
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        val constraintStr = s"CONSTRAINT pk1 PRIMARY KEY (id) $characteristic"
        sql(s"CREATE TABLE $t (id bigint) $defaultUsing")
        sql(s"REPLACE TABLE $t (id bigint, data string, $constraintStr) $defaultUsing")
        val table = loadTable(nonPartitionCatalog, "ns", "tbl")
        assert(table.constraints.length == 1)
        val constraint = table.constraints.head
        assert(constraint.name() == "pk1")
        assert(constraint.toDDL == s"CONSTRAINT pk1 PRIMARY KEY (id) $expectedDDL")
      }
    }
  }

  test("Replace table with primary key constraint using atomic catalog") {
    validConstraintCharacteristics.foreach { case (characteristic, expectedDDL) =>
      withNamespaceAndTable("ns", "tbl", atomicCatalog) { t =>
        val constraintStr = s"CONSTRAINT pk1 PRIMARY KEY (id) $characteristic"
        sql(s"CREATE TABLE $t (id bigint) $defaultUsing")
        sql(s"REPLACE TABLE $t (id bigint, data string, $constraintStr) $defaultUsing")
        val table = loadTable(atomicCatalog, "ns", "tbl")
        assert(table.constraints.length == 1)
        val constraint = table.constraints.head
        assert(constraint.name() == "pk1")
        assert(constraint.toDDL == s"CONSTRAINT pk1 PRIMARY KEY (id) $expectedDDL")
      }
    }
  }

  test("Add duplicated primary key constraint") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id bigint, data string) $defaultUsing")
      assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)

      sql(s"ALTER TABLE $t ADD CONSTRAINT pk1 PRIMARY KEY (id)")
      // Constraint names are case-insensitive
      Seq("pk1", "PK1").foreach { name =>
        val error = intercept[AnalysisException] {
          sql(s"ALTER TABLE $t ADD CONSTRAINT $name PRIMARY KEY (id)")
        }
        checkError(
          exception = error,
          condition = "CONSTRAINT_ALREADY_EXISTS",
          sqlState = "42710",
          parameters = Map("constraintName" -> "pk1",
            "oldConstraint" -> "CONSTRAINT pk1 PRIMARY KEY (id) NOT ENFORCED NORELY")
        )
      }
    }
  }

  test("Add primary key constraint with multiple columns") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id1 bigint, id2 bigint, data string) $defaultUsing")
      assert(loadTable(nonPartitionCatalog, "ns", "tbl").constraints.isEmpty)

      sql(s"ALTER TABLE $t ADD CONSTRAINT pk1 PRIMARY KEY (id1, id2)")
      val table = loadTable(nonPartitionCatalog, "ns", "tbl")
      assert(table.constraints.length == 1)
      val constraint = table.constraints.head
      assert(constraint.name() == "pk1")
      assert(constraint.toDDL ==
        "CONSTRAINT pk1 PRIMARY KEY (id1, id2) NOT ENFORCED NORELY")
    }
  }

  test("RELY primary key eliminates redundant DISTINCT") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id bigint, CONSTRAINT pk PRIMARY KEY (id) RELY) $defaultUsing")

      val optimizedPlan = sql(s"SELECT DISTINCT id FROM $t").queryExecution.optimizedPlan

      assert(!optimizedPlan.exists(_.isInstanceOf[Aggregate]), optimizedPlan.toString)
    }
  }

  test("NORELY primary key does not eliminate DISTINCT") {
    withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
      sql(s"CREATE TABLE $t (id bigint, CONSTRAINT pk PRIMARY KEY (id)) $defaultUsing")

      val optimizedPlan = sql(s"SELECT DISTINCT id FROM $t").queryExecution.optimizedPlan

      assert(optimizedPlan.exists(_.isInstanceOf[Aggregate]), optimizedPlan.toString)
    }
  }

  for {
    (dataType, values) <- Seq(
      "boolean" -> "(false), (true)",
      "tinyint" -> "(-128), (127)",
      "smallint" -> "(-32768), (32767)",
      "int" -> "(-2147483648), (2147483647)",
      "bigint" -> "(-9223372036854775808), (9223372036854775807)",
      "float" -> "(-1.5), (-0.0), (2.5), (CAST('NaN' AS FLOAT))",
      "double" -> "(-1.5), (-0.0), (2.5), (CAST('NaN' AS DOUBLE))",
      "decimal(10, 2)" -> "(-123.45), (678.90)",
      "string" -> "('a'), ('bb')",
      "binary" -> "(X'00'), (X'FF')",
      "date" -> "(DATE '2020-01-01'), (DATE '2020-01-02')",
      "timestamp" -> "(TIMESTAMP '2020-01-01 00:00:00'), (TIMESTAMP '2020-01-02 00:00:00')",
      "timestamp_ntz" ->
        "(TIMESTAMP_NTZ '2020-01-01 00:00:00'), (TIMESTAMP_NTZ '2020-01-02 00:00:00')",
      "interval year to month" -> "(INTERVAL '1-2' YEAR TO MONTH), (INTERVAL '2-3' YEAR TO MONTH)",
      "interval day to second" ->
        "(INTERVAL '1 01:02:03' DAY TO SECOND), (INTERVAL '2 02:03:04' DAY TO SECOND)",
      "array<int>" -> "(array(1, 2)), (array(1, 3))",
      "struct<a: int, b: string>" -> ("(named_struct('a', 1, 'b', 'a')), " +
        "(named_struct('a', 1, 'b', 'b'))"),
      "char(5)" -> "('a'), ('bb')",
      "varchar(5)" -> "('a'), ('bb')")
    (standard, padding) <- if (dataType.startsWith("char") || dataType.startsWith("varchar")) {
      Seq((false, false), (false, true), (true, true))
    } else {
      Seq((false, true))
    }
    rely <- Seq(true, false)
  } {
    test(s"primary key DISTINCT: $dataType, standard=$standard, padding=$padding, rely=$rely") {
      withSQLConf(
          SQLConf.PROPAGATE_DISTINCT_KEYS_ENABLED.key -> "true",
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.CHAR_AS_VARCHAR.key -> "false",
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString,
          SQLConf.READ_SIDE_CHAR_PADDING.key -> padding.toString) {
        withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
          val characteristic = if (rely) "RELY" else "NORELY"
          sql(s"CREATE TABLE $t (id $dataType, " +
            s"CONSTRAINT pk PRIMARY KEY (id) $characteristic) $defaultUsing")
          sql(s"INSERT INTO $t VALUES $values")
          if (!rely) {
            sql(s"INSERT INTO $t VALUES $values")
          }

          val query = s"SELECT DISTINCT id FROM $t"
          val expected = withSQLConf(SQLConf.PROPAGATE_DISTINCT_KEYS_ENABLED.key -> "false") {
            sql(query).collect().toSeq
          }
          val df = sql(query)
          checkAnswer(df, expected)

          val plan = df.queryExecution.optimizedPlan
          val scan = plan.collectFirst { case r: DataSourceV2ScanRelation => r }.get
          assert(scan.distinctKeys.nonEmpty == rely, plan.toString)
          val eliminated = rely && dataType != "float" && dataType != "double"
          assert(plan.exists(_.isInstanceOf[Aggregate]) == !eliminated, plan.toString)
        }
      }
    }
  }

  for {
    dataType <- Seq("char(5)", "varchar(5)")
    standard <- Seq(false, true)
    rely <- Seq(false, true)
    inScan <- Seq(false, true)
  } {
    test(s"primary key read normalization: $dataType, standard=$standard, " +
        s"rely=$rely, inScan=$inScan") {
      withSQLConf(
          SQLConf.PROPAGATE_DISTINCT_KEYS_ENABLED.key -> "true",
          SQLConf.LEGACY_CHAR_VARCHAR_AS_STRING.key -> "false",
          SQLConf.CHAR_AS_VARCHAR.key -> "false",
          SQLConf.PRESERVE_CHAR_VARCHAR_TYPE_INFO.key -> "false",
          SQLConf.CHAR_VARCHAR_STANDARD_SEMANTICS.key -> standard.toString,
          SQLConf.CHAR_VARCHAR_READ_SIDE_IN_SCAN_ENABLED.key -> inScan.toString,
          SQLConf.READ_SIDE_CHAR_PADDING.key -> "true") {
        withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
          val characteristic = if (rely) "RELY" else "NORELY"
          sql(s"CREATE TABLE $t (id $dataType, tenant int, " +
            s"CONSTRAINT pk PRIMARY KEY (id, tenant) $characteristic) $defaultUsing")
          val table = spark.sessionState.catalogManager.catalog(nonPartitionCatalog)
            .asInstanceOf[TableCatalog].loadTable(Identifier.of(Array("ns"), "tbl"))
            .asInstanceOf[InMemoryTable]
          val schema = CatalogV2Util.v2ColumnsToStructType(table.columns())
          val rows = new BufferedRows(Seq.empty, schema)
            .withRow(InternalRow(UTF8String.fromString("a"), 1))
            .withRow(InternalRow(UTF8String.fromString("a "), 2))
            .withRow(InternalRow(UTF8String.fromString("abcde "), 3))
            .withRow(InternalRow(UTF8String.fromString("abcde"), 4))
          table.withData(Array(rows))

          val normalized = dataType.startsWith("char")
          val short = if (normalized) Seq("a    ", "a    ") else Seq("a", "a ")
          val long = if (standard) Seq("abcde", "abcde") else Seq("abcde ", "abcde")
          val values = short ++ long
          val complete = sql(s"SELECT DISTINCT id, tenant FROM $t")
          checkAnswer(complete, values.zipWithIndex.map { case (id, index) => Row(id, index + 1) })
          assert(complete.queryExecution.optimizedPlan.exists(_.isInstanceOf[Aggregate]) == !rely)

          val partial = sql(s"SELECT DISTINCT id FROM $t")
          checkAnswer(partial, values.distinct.map(Row(_)))
          assert(partial.queryExecution.optimizedPlan.exists(_.isInstanceOf[Aggregate]))

          if (standard) {
            table.withData(Array(new BufferedRows(Seq.empty, schema)
              .withRow(InternalRow(UTF8String.fromString("abcdef"), 5))))
            checkError(
              exception = intercept[SparkRuntimeException] {
                sql(s"SELECT DISTINCT id, tenant FROM $t").collect()
              },
              condition = "EXCEED_LIMIT_LENGTH",
              parameters = Map("limit" -> "5"))
          }
        }
      }
    }
  }

  test("composite RELY primary key eliminates DISTINCT only for the complete key") {
    withSQLConf(SQLConf.PROPAGATE_DISTINCT_KEYS_ENABLED.key -> "true") {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (tenant_id bigint, order_id bigint, data string, " +
          s"CONSTRAINT pk PRIMARY KEY (tenant_id, order_id) RELY) $defaultUsing")
        sql(s"INSERT INTO $t VALUES (1, 10, 'a'), (1, 11, 'b'), (2, 10, 'c')")

        val complete = sql(s"SELECT DISTINCT tenant_id, order_id FROM $t")
        val completePlan = complete.queryExecution.optimizedPlan
        assert(!completePlan.exists(_.isInstanceOf[Aggregate]), completePlan.toString)
        val scan = completePlan.collectFirst { case r: DataSourceV2ScanRelation => r }.get
        assert(scan.distinctKeys.size == 1)
        assert(scan.distinctKeys.head.size == 2)
        checkAnswer(complete, Seq(Row(1L, 10L), Row(1L, 11L), Row(2L, 10L)))

        Seq("tenant_id" -> Seq(Row(1L), Row(2L)),
          "order_id" -> Seq(Row(10L), Row(11L))).foreach { case (column, expected) =>
          val partial = sql(s"SELECT DISTINCT $column FROM $t")
          val partialPlan = partial.queryExecution.optimizedPlan
          assert(partialPlan.exists(_.isInstanceOf[Aggregate]), partialPlan.toString)
          val scan = partialPlan.collectFirst { case r: DataSourceV2ScanRelation => r }.get
          assert(scan.distinctKeys.isEmpty, partialPlan.toString)
          checkAnswer(partial, expected)
        }
      }
    }
  }

  test("case-sensitive primary key eliminates DISTINCT only for the key column") {
    withSQLConf(
        SQLConf.CASE_SENSITIVE.key -> "true",
        SQLConf.PROPAGATE_DISTINCT_KEYS_ENABLED.key -> "true") {
      withNamespaceAndTable("ns", "tbl", nonPartitionCatalog) { t =>
        sql(s"CREATE TABLE $t (id bigint, ID bigint, " +
          s"CONSTRAINT pk PRIMARY KEY (id) RELY) $defaultUsing")
        sql(s"INSERT INTO $t VALUES (1, 7), (2, 7)")

        val key = sql(s"SELECT DISTINCT id FROM $t")
        val keyPlan = key.queryExecution.optimizedPlan
        assert(!keyPlan.exists(_.isInstanceOf[Aggregate]), keyPlan.toString)
        checkAnswer(key, Seq(Row(1L), Row(2L)))

        val nonKey = sql(s"SELECT DISTINCT ID FROM $t")
        val nonKeyPlan = nonKey.queryExecution.optimizedPlan
        assert(nonKeyPlan.exists(_.isInstanceOf[Aggregate]), nonKeyPlan.toString)
        checkAnswer(nonKey, Seq(Row(7L)))
      }
    }
  }
}
