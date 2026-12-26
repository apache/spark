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

import java.io.File
import java.time.LocalDateTime

import org.scalactic.Equality

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.SchemaPruningTest
import org.apache.spark.sql.catalyst.expressions.{Concat, Expression, GetArrayStructFields, Size}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{Expand, Generate}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, FileScan}
import org.apache.spark.sql.execution.streaming.runtime.StreamingQueryWrapper
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._

abstract class SchemaPruningSuite
  extends FileBasedDataSourceTest
  with SchemaPruningTest
  with SharedSparkSession
  with AdaptiveSparkPlanHelper {
  case class FullName(first: String, middle: String, last: String)
  case class Company(name: String, address: String)
  case class Employer(id: Int, company: Company)
  case class Contact(
    id: Int,
    name: FullName,
    address: String,
    pets: Int,
    friends: Array[FullName] = Array.empty,
    relatives: Map[String, FullName] = Map.empty,
    employer: Employer = null,
    relations: Map[FullName, String] = Map.empty)
  case class Department(
    depId: Int,
    depName: String,
    contactId: Int,
    employer: Employer)

  override protected def sparkConf: SparkConf =
    super.sparkConf.set(SQLConf.ANSI_ENABLED.key, "false")

  case class Employee(id: Int, name: FullName, employer: Company)
  case class Team(members: Array[Employer])
  case class Organization(team: Team)

  val janeDoe = FullName("Jane", "X.", "Doe")
  val johnDoe = FullName("John", "Y.", "Doe")
  val susanSmith = FullName("Susan", "Z.", "Smith")

  val company = Company("abc", "123 Business Street")

  val employer = Employer(0, company)
  val employerWithNullCompany = Employer(1, null)
  val employerWithNullCompany2 = Employer(2, null)

  val contacts =
    Contact(0, janeDoe, "123 Main Street", 1, friends = Array(susanSmith),
      relatives = Map("brother" -> johnDoe), employer = employer,
      relations = Map(johnDoe -> "brother")) ::
    Contact(1, johnDoe, "321 Wall Street", 3, relatives = Map("sister" -> janeDoe),
      employer = employerWithNullCompany, relations = Map(janeDoe -> "sister")) :: Nil

  val departments =
    Department(0, "Engineering", 0, employer) ::
    Department(1, "Marketing", 1, employerWithNullCompany) ::
    Department(2, "Operation", 4, employerWithNullCompany2) :: Nil

  val employees = Employee(0, janeDoe, company) :: Employee(1, johnDoe, company) :: Nil
  val teams = Team(Array(employer)) :: Nil
  val organizations =
    Organization(Team(Array[Employer](null, employerWithNullCompany, employer))) :: Nil

  // two array levels; the first field of each struct is its smallest, which is the one the
  // `size(...) > 0` filters inferred for a non-outer explode read
  case class Part(pid: Int, label: String, weight: Double)
  case class Item(qty: Int, sku: String, parts: Array[Part])
  case class Order(id: Int, items: Array[Item])
  val orders =
    Order(0, Array(Item(1, "a", Array(Part(1, "p1", 1.5), Part(2, "p2", 2.5))),
      Item(2, "b", Array.empty))) ::
    Order(1, Array.empty) :: Nil
  // a null at each level of the chain: a null item, null `parts`, a null part, null `items`
  val ordersWithNulls =
    Order(0, Array(null, Item(1, "a", null), Item(2, "b", Array(null, Part(1, "p1", 1.5))))) ::
    Order(1, null) :: Nil
  // a column named like the position output of a posexplode over another column
  case class Point(a: Int, b: Int)
  case class Pair(x: Int, y: Int, z: String)
  case class Positioned(pos: Point, items: Array[Pair])
  val positioned =
    Positioned(Point(1, 2), Array(Pair(10, 20, "z1"), Pair(30, 40, "z2"))) :: Nil
  // struct map keys that are equal without their `id`
  case class Keyed(id: Int, key: Int, z: Int)
  case class KeyedMap(m: Map[Keyed, String])
  val keyedMaps =
    KeyedMap(Map(Keyed(1, 23, 17) -> "x", Keyed(2, 23, 17) -> "y")) :: Nil
  // struct map keys, equal without their `id`, inside an exploded element
  case class KeyedItem(idx: Int, note: String, m: Map[Keyed, String])
  case class KeyedItems(items: Array[KeyedItem])
  val keyedItems = KeyedItems(Array(KeyedItem(4, "n",
    Map(Keyed(1, 23, 17) -> "x", Keyed(2, 23, 17) -> "y")))) :: Nil
  // two array columns, each exploded by its own generator
  case class TwoArrays(a1: Array[Point], a2: Array[Pair])
  val twoArrays =
    TwoArrays(Array(Point(1, 2)), Array(Pair(10, 20, "z1"), Pair(30, 40, "z2"))) :: Nil

  // sorting the elements by `a` and by `b` gives different orders
  case class Ranked(a: Int, b: Int, c: Int)
  case class Ranking(id: Int, items: Array[Ranked])
  val rankings =
    Ranking(0, Array(Ranked(2, 10, 100), Ranked(1, 20, 200))) :: Ranking(1, Array.empty) :: Nil

  case class Matrix(id: Int, rows: Array[Array[Part]])
  val matrices =
    Matrix(0, Array(Array(Part(1, "p1", 1.5)), Array(Part(2, "p2", 2.5), Part(3, "p3", 3.5)))) ::
    Nil

  case class Name(first: String, last: String)
  case class BriefContact(id: Int, name: Name, address: String)

  private val briefContacts =
    BriefContact(2, Name("Janet", "Jones"), "567 Maple Drive") ::
    BriefContact(3, Name("Jim", "Jones"), "6242 Ash Street") :: Nil

  case class ContactWithDataPartitionColumn(
    id: Int,
    name: FullName,
    address: String,
    pets: Int,
    friends: Array[FullName] = Array(),
    relatives: Map[String, FullName] = Map(),
    employer: Employer = null,
    relations: Map[FullName, String] = Map(),
    p: Int)

  case class BriefContactWithDataPartitionColumn(id: Int, name: Name, address: String, p: Int)

  val contactsWithDataPartitionColumn =
    contacts.map {case Contact(id, name, address, pets, friends, relatives, employer, relations) =>
      ContactWithDataPartitionColumn(id, name, address, pets, friends, relatives, employer,
        relations, 1) }
  val briefContactsWithDataPartitionColumn =
    briefContacts.map { case BriefContact(id, name, address) =>
      BriefContactWithDataPartitionColumn(id, name, address, 2) }

  testSchemaPruning("select only top-level fields") {
    val query = sql("select address from contacts")
    checkScan(query, "struct<address:string>")
    checkAnswer(query.orderBy("id"),
      Row("123 Main Street") ::
      Row("321 Wall Street") ::
      Row("567 Maple Drive") ::
      Row("6242 Ash Street") ::
      Nil)
  }

  testSchemaPruning("select a single complex field with disabled nested schema pruning") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false") {
      val query = sql("select name.middle from contacts")
      checkScan(query, "struct<name:struct<first:string,middle:string,last:string>>")
      checkAnswer(query.orderBy("id"), Row("X.") :: Row("Y.") :: Row(null) :: Row(null) :: Nil)
    }
  }

  testSchemaPruning("select only input_file_name()") {
    val query = sql("select input_file_name() from contacts")
    checkScan(query, "struct<>")
  }

  testSchemaPruning("select only expressions without references") {
    val query = sql("select count(*) from contacts")
    checkScan(query, "struct<>")
    checkAnswer(query, Row(4))
  }

  testSchemaPruning("select a single complex field") {
    val query = sql("select name.middle from contacts")
    checkScan(query, "struct<name:struct<middle:string>>")
    checkAnswer(query.orderBy("id"), Row("X.") :: Row("Y.") :: Row(null) :: Row(null) :: Nil)
  }

  testSchemaPruning("select a single complex field and its parent struct") {
    val query = sql("select name.middle, name from contacts")
    checkScan(query, "struct<name:struct<first:string,middle:string,last:string>>")
    checkAnswer(query.orderBy("id"),
      Row("X.", Row("Jane", "X.", "Doe")) ::
      Row("Y.", Row("John", "Y.", "Doe")) ::
      Row(null, Row("Janet", null, "Jones")) ::
      Row(null, Row("Jim", null, "Jones")) ::
      Nil)
  }

  testSchemaPruning("select a single complex field array and its parent struct array") {
    val query = sql("select friends.middle, friends from contacts where p=1")
    checkScan(query,
      "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query.orderBy("id"),
      Row(Array("Z."), Array(Row("Susan", "Z.", "Smith"))) ::
      Row(Array.empty[String], Array.empty[Row]) ::
      Nil)
  }

  testSchemaPruning("SPARK-58735: size of an array of structs reads a single nested field") {
    val query = sql("select id, size(friends) from contacts where p=1")
    checkScan(query, "struct<id:int,friends:array<struct<first:string>>>")
    checkAnswer(query.orderBy("id"), Row(0, 1) :: Row(1, 0) :: Nil)
  }

  testSchemaPruning("select a single complex field from a map entry and its parent map entry") {
    val query =
      sql("select relatives[\"brother\"].middle, relatives[\"brother\"] from contacts where p=1")
    checkScan(query,
      "struct<relatives:map<string,struct<first:string,middle:string,last:string>>>")
    checkAnswer(query.orderBy("id"),
      Row("Y.", Row("John", "Y.", "Doe")) ::
      Row(null, null) ::
      Nil)
  }

  testSchemaPruning("select a single complex field and the partition column") {
    val query = sql("select name.middle, p from contacts")
    checkScan(query, "struct<name:struct<middle:string>>")
    checkAnswer(query.orderBy("id"),
      Row("X.", 1) :: Row("Y.", 1) :: Row(null, 2) :: Row(null, 2) :: Nil)
  }

  testSchemaPruning("partial schema intersection - select missing subfield") {
    val query = sql("select name.middle, address from contacts where p=2")
    checkScan(query, "struct<name:struct<middle:string>,address:string>")
    checkAnswer(query.orderBy("id"),
      Row(null, "567 Maple Drive") ::
      Row(null, "6242 Ash Street") :: Nil)
  }

  testSchemaPruning("no unnecessary schema pruning") {
    val query =
      sql("select id, name.last, name.middle, name.first, relatives[''].last, " +
        "relatives[''].middle, relatives[''].first, friends[0].last, friends[0].middle, " +
        "friends[0].first, pets, address from contacts where p=2")
    // We've selected every field in the schema. Therefore, no schema pruning should be performed.
    // We check this by asserting that the scanned schema of the query is identical to the schema
    // of the contacts relation, even though the fields are selected in different orders.
    checkScan(query,
      "struct<id:int,name:struct<first:string,middle:string,last:string>,address:string,pets:int," +
      "friends:array<struct<first:string,middle:string,last:string>>," +
      "relatives:map<string,struct<first:string,middle:string,last:string>>>")
    checkAnswer(query.orderBy("id"),
      Row(2, "Jones", null, "Janet", null, null, null, null, null, null, null, "567 Maple Drive") ::
      Row(3, "Jones", null, "Jim", null, null, null, null, null, null, null, "6242 Ash Street") ::
      Nil)
  }

  testSchemaPruning("empty schema intersection") {
    val query = sql("select name.middle from contacts where p=2")
    checkScan(query, "struct<name:struct<middle:string>>")
    checkAnswer(query.orderBy("id"),
      Row(null) :: Row(null) :: Nil)
  }

  testSchemaPruning("select a single complex field and in where clause") {
    val query1 = sql("select name.first from contacts where name.first = 'Jane'")
    checkScan(query1, "struct<name:struct<first:string>>")
    checkAnswer(query1, Row("Jane") :: Nil)

    val query2 = sql("select name.first, name.last from contacts where name.first = 'Jane'")
    checkScan(query2, "struct<name:struct<first:string,last:string>>")
    checkAnswer(query2, Row("Jane", "Doe") :: Nil)

    val query3 = sql("select name.first from contacts " +
      "where employer.company.name = 'abc' and p = 1")
    checkScan(query3, "struct<name:struct<first:string>," +
      "employer:struct<company:struct<name:string>>>")
    checkAnswer(query3, Row("Jane") :: Nil)

    val query4 = sql("select name.first, employer.company.name from contacts " +
      "where employer.company is not null and p = 1")
    checkScan(query4, "struct<name:struct<first:string>," +
      "employer:struct<company:struct<name:string>>>")
    checkAnswer(query4, Row("Jane", "abc") :: Nil)
  }

  testSchemaPruning("select nullable complex field and having is not null predicate") {
    val query = sql("select employer.company from contacts " +
      "where employer is not null and p = 1")
    checkScan(query, "struct<employer:struct<company:struct<name:string,address:string>>>")
    checkAnswer(query, Row(Row("abc", "123 Business Street")) :: Row(null) :: Nil)
  }

  testSchemaPruning("select a single complex field and is null expression in project") {
    val query = sql("select name.first, address is not null from contacts")
    checkScan(query, "struct<name:struct<first:string>,address:string>")
    checkAnswer(query.orderBy("id"),
      Row("Jane", true) :: Row("John", true) :: Row("Janet", true) :: Row("Jim", true) :: Nil)
  }

  testSchemaPruning("select a single complex field array and in clause") {
    val query = sql("select friends.middle from contacts where friends.first[0] = 'Susan'")
    checkScan(query,
      "struct<friends:array<struct<first:string,middle:string>>>")
    checkAnswer(query.orderBy("id"),
      Row(Array("Z.")) :: Nil)
  }

  testSchemaPruning("select a single complex field from a map entry and in clause") {
    val query =
      sql("select relatives[\"brother\"].middle from contacts " +
        "where relatives[\"brother\"].first = 'John'")
    checkScan(query,
      "struct<relatives:map<string,struct<first:string,middle:string>>>")
    checkAnswer(query.orderBy("id"),
      Row("Y.") :: Nil)
  }

  testSchemaPruning("select one complex field and having is null predicate on another " +
      "complex field") {
    val query = sql("select * from contacts")
      .where("name.middle is not null")
      .select(
        "id",
        "name.first",
        "name.middle",
        "name.last"
      )
      .where("last = 'Jones'")
      .select(count("id")).toDF()
    checkScan(query,
      "struct<id:int,name:struct<middle:string,last:string>>")
    checkAnswer(query, Row(0) :: Nil)
  }

  testSchemaPruning("select one deep nested complex field and having is null predicate on " +
      "another deep nested complex field") {
    val query = sql("select * from contacts")
      .where("employer.company.address is not null")
      .selectExpr(
        "id",
        "name.first",
        "name.middle",
        "name.last",
        "employer.id as employer_id"
      )
      .where("employer_id = 0")
      .select(count("id")).toDF()
    checkScan(query,
      "struct<id:int,employer:struct<id:int,company:struct<address:string>>>")
    checkAnswer(query, Row(1) :: Nil)
  }

  testSchemaPruning("select nested field from a complex map key using map_keys") {
    val query = sql("select map_keys(relations).middle[0], p from contacts")
    checkScan(query, "struct<relations:map<struct<middle:string>,string>>")
    checkAnswer(query, Row("Y.", 1) :: Row("X.", 1) :: Row(null, 2) :: Row(null, 2) :: Nil)
  }

  testSchemaPruning("select nested field from a complex map value using map_values") {
    val query = sql("select map_values(relatives).middle[0], p from contacts")
    checkScan(query, "struct<relatives:map<string,struct<middle:string>>>")
    checkAnswer(query, Row("Y.", 1) :: Row("X.", 1) :: Row(null, 2) :: Row(null, 2) :: Nil)
  }

  testSchemaPruning("select explode of nested field of array of struct") {
    // Config combinations
    val configs = Seq((true, true), (true, false), (false, true), (false, false))

    configs.foreach { case (nestedPruning, nestedPruningOnExpr) =>
      withSQLConf(
          SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> nestedPruning.toString,
          SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> nestedPruningOnExpr.toString) {
        val query1 = spark.table("contacts")
          .select(explode(col("friends.first")))
        if (nestedPruning) {
          // If `NESTED_SCHEMA_PRUNING_ENABLED` is enabled,
          // even disabling `NESTED_PRUNING_ON_EXPRESSIONS`,
          // nested schema is still pruned at scan node.
          checkScan(query1, "struct<friends:array<struct<first:string>>>")
        } else {
          checkScan(query1, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
        }
        checkAnswer(query1, Row("Susan") :: Nil)

        val query2 = spark.table("contacts")
          .select(explode(col("friends.first")), col("friends.middle"))
        if (nestedPruning) {
          checkScan(query2, "struct<friends:array<struct<first:string,middle:string>>>")
        } else {
          checkScan(query2, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
        }
        checkAnswer(query2, Row("Susan", Array("Z.")) :: Nil)

        val query3 = spark.table("contacts")
          .select(explode(col("friends.first")), col("friends.middle"), col("friends.last"))
        checkScan(query3, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
        checkAnswer(query3, Row("Susan", Array("Z."), Array("Smith")) :: Nil)
      }
    }
  }

  testSchemaPruning("SPARK-34956: select multiple fields of an exploded array of struct") {
    val exploded = spark.table("contacts").select(explode(col("friends")).as("friend"))

    val query1 = exploded.select(col("friend.first"), col("friend.last"))
    checkGeneratorScan(query1, "struct<friends:array<struct<first:string,last:string>>>")
    checkAnswer(query1, Row("Susan", "Smith") :: Nil)

    // a filter between the generator and the projection reads its fields too
    // (`first` is also read by the `size(friends) > 0` filter inferred for the explode)
    val query2 = exploded.where(col("friend.middle").isNotNull).select(col("friend.first"))
    checkGeneratorScan(query2, "struct<friends:array<struct<first:string,middle:string>>>")
    checkAnswer(query2, Row("Susan") :: Nil)

    val query3 = sql(
      "select id, pos, friend.first, friend.last from contacts " +
        "lateral view outer posexplode(friends) t as pos, friend")
    checkGeneratorScan(query3, "struct<id:int,friends:array<struct<first:string,last:string>>>")
    // contacts 2 and 3 have no friends column, so the outer generator gives them a null row too
    checkAnswer(query3,
      Row(0, 0, "Susan", "Smith") :: Row(1, null, null, null) ::
        Row(2, null, null, null) :: Row(3, null, null, null) :: Nil)
  }

  testSchemaPruning("SPARK-34956: an exploded element used whole is not pruned") {
    val query = spark.table("contacts")
      .select(explode(col("friends")).as("friend"))
      .select(col("friend"), col("friend.first"))
    checkGeneratorScan(query,
      "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query, Row(Row("Susan", "Z.", "Smith"), "Susan") :: Nil)
  }

  testSchemaPruning("SPARK-34956: an unused exploded element reads a single field") {
    // only the array sizes are needed; the `size(friends) > 0` filter inferred for the inner
    // explode already reads the same (smallest) field
    val query1 = sql("select id from contacts lateral view explode(friends) t as friend")
    checkGeneratorScan(query1, "struct<id:int,friends:array<struct<first:string>>>")
    checkAnswer(query1, Row(0) :: Nil)

    val query2 = sql("select id from contacts lateral view outer explode(friends) t as friend")
    checkGeneratorScan(query2, "struct<id:int,friends:array<struct<first:string>>>")
    checkAnswer(query2, Row(0) :: Row(1) :: Row(2) :: Row(3) :: Nil)
  }

  testSchemaPruning("SPARK-34956: aggregate over fields of an exploded array of struct") {
    val query = sql(
      "select id, count(friend.first), max(friend.last) " +
        "from contacts lateral view explode(friends) t as friend group by id")
    checkGeneratorScan(query, "struct<id:int,friends:array<struct<first:string,last:string>>>")
    checkAnswer(query, Row(0, 1L, "Smith") :: Nil)
  }

  testSchemaPruning("SPARK-34956: fields of an exploded array of struct - case-insensitivity") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val query = sql(
        "select friend.FIRST, friend.Last from contacts lateral view explode(friends) t as friend")
      checkGeneratorScan(query, "struct<friends:array<struct<first:string,last:string>>>")
      checkAnswer(query, Row("Susan", "Smith") :: Nil)
    }
  }

  testSchemaPruning("SPARK-34956: pruning through a generator can be disabled") {
    withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_THROUGH_GENERATE_ENABLED.key -> "false") {
      val query = spark.table("contacts")
        .select(explode(col("friends")).as("friend"))
        .select(col("friend.first"), col("friend.last"))
      // the whole array on every format, so not through `checkGeneratorScan`, which pins the flag
      checkScan(query, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
      checkAnswer(query, Row("Susan", "Smith") :: Nil)
    }
  }

  testSchemaPruning("SPARK-34956: a single field is still pushed into the generator") {
    val query = spark.table("contacts")
      .select(explode(col("friends")).as("friend"))
      .select(col("friend.first"))
    checkGeneratorScan(query, "struct<friends:array<struct<first:string>>>")
    // GeneratorNestedColumnAliasing rewrote `explode(friends)` into `explode(friends.first)`
    // before schema pruning, which leaves nothing to prune through the generator
    val generatorInputTypes = query.queryExecution.optimizedPlan.collect {
      case g: Generate => g.generator.children.head.dataType
    }
    assert(generatorInputTypes === Seq(ArrayType(StringType)))
    checkAnswer(query, Row("Susan") :: Nil)
  }

  private val explodeOrderParts = "from orders lateral view outer explode(items) t1 as item " +
    "lateral view outer explode(item.parts) t2 as part"

  test("SPARK-47230: a field of the inner element of two chained explodes") {
    withDataSourceTable(orders, "orders") {
      val query1 = sql(s"select id, part.pid $explodeOrderParts")
      checkGeneratorScan(query1, "struct<id:int,items:array<struct<parts:array<struct<pid:int>>>>>")
      checkAnswer(query1, Row(0, 1) :: Row(0, 2) :: Row(0, null) :: Row(1, null) :: Nil)

      // the inferred `size(items) > 0` filter reads the smallest field of the outer element
      val query2 = sql("select part.pid from orders lateral view explode(items) t1 as item " +
        "lateral view explode(item.parts) t2 as part")
      checkGeneratorScan(query2,
        "struct<items:array<struct<qty:int,parts:array<struct<pid:int>>>>>")
      checkAnswer(query2, Row(1) :: Row(2) :: Nil)
    }
  }

  test("SPARK-47230: multiple fields of the inner element of two chained explodes") {
    withDataSourceTable(orders, "orders") {
      val query = sql(s"select part.pid, part.label $explodeOrderParts")
      checkGeneratorScan(query,
        "struct<items:array<struct<parts:array<struct<pid:int,label:string>>>>>")
      checkAnswer(query,
        Row(1, "p1") :: Row(2, "p2") :: Row(null, null) :: Row(null, null) :: Nil)
    }
  }

  test("SPARK-47230: fields of both elements of two chained explodes") {
    withDataSourceTable(orders, "orders") {
      val query = sql(s"select item.sku, part.label, part.weight $explodeOrderParts")
      checkGeneratorScan(query,
        "struct<items:array<struct<sku:string,parts:array<struct<label:string,weight:double>>>>>")
      checkAnswer(query,
        Row("a", "p1", 1.5) :: Row("a", "p2", 2.5) :: Row("b", null, null) ::
          Row(null, null, null) :: Nil)
    }
  }

  test("SPARK-47230: two chained posexplodes") {
    withDataSourceTable(orders, "orders") {
      val query = sql("select i, j, part.label from orders " +
        "lateral view outer posexplode(items) t1 as i, item " +
        "lateral view outer posexplode(item.parts) t2 as j, part")
      checkGeneratorScan(query, "struct<items:array<struct<parts:array<struct<label:string>>>>>")
      checkAnswer(query,
        Row(0, 0, "p1") :: Row(0, 1, "p2") :: Row(1, null, null) :: Row(null, null, null) :: Nil)
    }
  }

  test("SPARK-47230: aggregate over fields of two chained explodes") {
    withDataSourceTable(orders, "orders") {
      val query = sql(s"select id, count(part.pid), max(item.sku) $explodeOrderParts group by id")
      checkGeneratorScan(query,
        "struct<id:int,items:array<struct<sku:string,parts:array<struct<pid:int>>>>>")
      checkAnswer(query, Row(0, 2L, "b") :: Row(1, 0L, null) :: Nil)
    }
  }

  test("SPARK-47230: an inner element used whole is not pruned") {
    withDataSourceTable(orders, "orders") {
      val query = sql(s"select item.sku, part $explodeOrderParts")
      checkGeneratorScan(query, "struct<items:array<struct<sku:string," +
        "parts:array<struct<pid:int,label:string,weight:double>>>>>")
      checkAnswer(query,
        Row("a", Row(1, "p1", 1.5)) :: Row("a", Row(2, "p2", 2.5)) :: Row("b", null) ::
          Row(null, null) :: Nil)
    }
  }

  test("SPARK-47230: a filter on the exploded array column itself") {
    withDataSourceTable(orders, "orders") {
      // `size(items)` reads the smallest field of `items`, the explode reads `sku`
      val query = sql("select item.sku from orders lateral view explode(items) t1 as item " +
        "where size(items) > 1")
      checkGeneratorScan(query, "struct<items:array<struct<qty:int,sku:string>>>")
      checkAnswer(query, Row("a") :: Row("b") :: Nil)
    }
  }

  test("SPARK-47230: non-adjacent fields of the inner element") {
    withDataSourceTable(orders, "orders") {
      val query = sql(s"select part.pid, part.weight $explodeOrderParts")
      checkGeneratorScan(query,
        "struct<items:array<struct<parts:array<struct<pid:int,weight:double>>>>>")
      checkAnswer(query,
        Row(1, 1.5) :: Row(2, 2.5) :: Row(null, null) :: Row(null, null) :: Nil)
    }
  }

  test("SPARK-47230: an outer element used whole above an inner explode") {
    withDataSourceTable(orders, "orders") {
      val query = sql(s"select item, part.pid $explodeOrderParts")
      checkGeneratorScan(query, "struct<items:array<struct<qty:int,sku:string," +
        "parts:array<struct<pid:int,label:string,weight:double>>>>>")
      val itemA = Row(1, "a", Seq(Row(1, "p1", 1.5), Row(2, "p2", 2.5)))
      checkAnswer(query,
        Row(itemA, 1) :: Row(itemA, 2) :: Row(Row(2, "b", Seq.empty), null) ::
          Row(null, null) :: Nil)
    }
  }

  test("SPARK-47230: chains mixing explode and posexplode") {
    withDataSourceTable(orders, "orders") {
      // the position of the outer level and a field of the inner one
      val query1 = sql("select i, part.label from orders " +
        "lateral view outer posexplode(items) t1 as i, item " +
        "lateral view outer explode(item.parts) t2 as part")
      checkGeneratorScan(query1, "struct<items:array<struct<parts:array<struct<label:string>>>>>")
      checkAnswer(query1,
        Row(0, "p1") :: Row(0, "p2") :: Row(1, null) :: Row(null, null) :: Nil)

      val query2 = sql("select part.label, j from orders " +
        "lateral view outer explode(items) t1 as item " +
        "lateral view outer posexplode(item.parts) t2 as j, part")
      checkGeneratorScan(query2, "struct<items:array<struct<parts:array<struct<label:string>>>>>")
      checkAnswer(query2,
        Row("p1", 0) :: Row("p2", 1) :: Row(null, null) :: Row(null, null) :: Nil)
    }
  }

  test("SPARK-47230: an array of arrays of structs exploded twice") {
    withDataSourceTable(matrices, "matrices") {
      val explodeCells = "from matrices lateral view outer explode(rows) t1 as r " +
        "lateral view outer explode(r) t2 as cell"
      val query1 = sql(s"select cell.pid $explodeCells")
      checkGeneratorScan(query1, "struct<rows:array<array<struct<pid:int>>>>")
      checkAnswer(query1, Row(1) :: Row(2) :: Row(3) :: Nil)

      val query2 = sql(s"select cell.pid, cell.weight $explodeCells")
      checkGeneratorScan(query2, "struct<rows:array<array<struct<pid:int,weight:double>>>>")
      checkAnswer(query2, Row(1, 1.5) :: Row(2, 2.5) :: Row(3, 3.5) :: Nil)
    }
  }

  test("SPARK-47230: an exploded array inside a struct") {
    withDataSourceTable(organizations, "organizations") {
      val query = sql("select m.id, m.company.name from organizations " +
        "lateral view outer explode(team.members) t as m")
      checkGeneratorScan(query,
        "struct<team:struct<members:array<struct<id:int,company:struct<name:string>>>>>")
      checkAnswer(query, Row(null, null) :: Row(1, null) :: Row(0, "abc") :: Nil)
    }
  }

  test("SPARK-47230: a generator whose input is not a field of the one below") {
    withDataSourceTable(orders, "orders") {
      val query = sql("select tag from orders lateral view outer explode(items) t1 as item " +
        "lateral view outer explode(array(item.sku, 'x')) t2 as tag")
      checkGeneratorScan(query, "struct<items:array<struct<sku:string>>>")
      checkAnswer(query,
        Row("a") :: Row("x") :: Row("b") :: Row("x") :: Row(null) :: Row("x") :: Nil)
    }
  }

  testSchemaPruning("SPARK-47230: references in another case than the generator alias") {
    // a reference keeps the name it was written with, e.g. `FRIEND` for the element `friend`
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val explodeFriends = "from contacts lateral view outer explode(friends) t as friend"
      val friends = Row("Z.", "Smith") :: Row(null, null) :: Row(null, null) ::
        Row(null, null) :: Nil
      val query1 = sql(s"select FRIEND.middle, FRIEND.last $explodeFriends")
      checkGeneratorScan(query1, "struct<friends:array<struct<middle:string,last:string>>>")
      checkAnswer(query1, friends)

      // the same element in two cases
      val query2 = sql(s"select FRIEND.middle, friend.last $explodeFriends")
      checkGeneratorScan(query2, "struct<friends:array<struct<middle:string,last:string>>>")
      checkAnswer(query2, friends)

      // an inner element, and the input of the inner generator
      withDataSourceTable(orders, "orders") {
        val query3 = sql("select PART.pid, PART.weight from orders " +
          "lateral view outer explode(items) t1 as item " +
          "lateral view outer explode(ITEM.parts) t2 as part")
        checkGeneratorScan(query3,
          "struct<items:array<struct<parts:array<struct<pid:int,weight:double>>>>>")
        checkAnswer(query3,
          Row(1, 1.5) :: Row(2, 2.5) :: Row(null, null) :: Row(null, null) :: Nil)
      }
    }
  }

  test("SPARK-47230: functions over fields of an exploded element") {
    withDataSourceTable(orders, "orders") {
      val explodeItems = "from orders lateral view outer explode(items) t1 as item"
      val query1 = sql(s"select item.sku, transform(item.parts, p -> p.pid) $explodeItems")
      checkGeneratorScan(query1,
        "struct<items:array<struct<sku:string,parts:array<struct<pid:int>>>>>")
      checkAnswer(query1, Row("a", Seq(1, 2)) :: Row("b", Seq.empty) :: Row(null, null) :: Nil)

      val query2 = sql(s"select item.sku, exists(item.parts, p -> p.weight > 2) $explodeItems")
      checkGeneratorScan(query2,
        "struct<items:array<struct<sku:string,parts:array<struct<weight:double>>>>>")
      checkAnswer(query2, Row("a", true) :: Row("b", false) :: Row(null, null) :: Nil)

      val query3 = sql(s"select item.sku, item.parts[0].pid $explodeItems")
      checkGeneratorScan(query3,
        "struct<items:array<struct<sku:string,parts:array<struct<pid:int>>>>>")
      checkAnswer(query3, Row("a", 1) :: Row("b", null) :: Row(null, null) :: Nil)
    }
  }

  test("SPARK-47230: chained elements with the same name") {
    withDataSourceTable(orders, "orders") {
      // the second `x` replaces the first one, but both are in the plan
      val query1 = spark.table("orders")
        .select(explode_outer(col("items")).as("x"))
        .select(explode_outer(col("x.parts")).as("x"))
        .select(col("x.pid"), col("x.weight"))
      checkGeneratorScan(query1,
        "struct<items:array<struct<parts:array<struct<pid:int,weight:double>>>>>")
      checkAnswer(query1,
        Row(1, 1.5) :: Row(2, 2.5) :: Row(null, null) :: Row(null, null) :: Nil)

      // a field of the first `x` and of the second `x`
      val query2 = spark.table("orders")
        .select(explode_outer(col("items")).as("x"))
        .select(col("x.sku"), explode_outer(col("x.parts")).as("x"))
        .select(col("sku"), col("x.label"))
      checkGeneratorScan(query2,
        "struct<items:array<struct<sku:string,parts:array<struct<label:string>>>>>")
      checkAnswer(query2,
        Row("a", "p1") :: Row("a", "p2") :: Row("b", null) :: Row(null, null) :: Nil)
    }
  }

  test("SPARK-47230: nulls at each level of two chained explodes") {
    withDataSourceTable(ordersWithNulls, "orders") {
      val query1 = sql(s"select id, part.pid, part.weight $explodeOrderParts")
      checkGeneratorScan(query1,
        "struct<id:int,items:array<struct<parts:array<struct<pid:int,weight:double>>>>>")
      checkAnswer(query1,
        Row(0, null, null) :: Row(0, null, null) :: Row(0, null, null) :: Row(0, 1, 1.5) ::
          Row(1, null, null) :: Nil)

      // not outer: the inferred `size(...) > 0` filters drop the nulls
      val query2 = sql("select id, part.pid, part.weight from orders " +
        "lateral view explode(items) t1 as item lateral view explode(item.parts) t2 as part")
      checkGeneratorScan(query2, "struct<id:int,items:array<struct<qty:int," +
        "parts:array<struct<pid:int,weight:double>>>>>")
      checkAnswer(query2, Row(0, null, null) :: Row(0, 1, 1.5) :: Nil)

      // `size` of a null array is -1 here (ANSI mode is off in this suite)
      val query3 = sql("select id, size(item.parts) from orders " +
        "lateral view outer explode(items) t1 as item")
      checkGeneratorScan(query3, "struct<id:int,items:array<struct<parts:array<struct<pid:int>>>>>")
      checkAnswer(query3, Row(0, -1) :: Row(0, -1) :: Row(0, 2) :: Row(1, -1) :: Nil)

      // the element is not read: only the array sizes are needed
      val query4 = sql("select id from orders lateral view outer explode(items) t1 as item")
      checkGeneratorScan(query4, "struct<id:int,items:array<struct<qty:int>>>")
      checkAnswer(query4, Row(0) :: Row(0) :: Row(0) :: Row(1) :: Nil)
    }
  }

  testSchemaPruning("SPARK-47230: an explode of a map reads the map whole") {
    // a map is not pruned through, alone or in a chain with an array
    val query1 = sql(
      "select k, v.first, v.last from contacts lateral view explode(relatives) t as k, v")
    checkGeneratorScan(query1,
      "struct<relatives:map<string,struct<first:string,middle:string,last:string>>>")
    checkAnswer(query1, Row("brother", "John", "Doe") :: Row("sister", "Jane", "Doe") :: Nil)

    val query2 = sql("select friend.first, friend.last, v.last from contacts " +
      "lateral view explode(friends) t1 as friend lateral view explode(relatives) t2 as k, v")
    checkGeneratorScan(query2, "struct<friends:array<struct<first:string,last:string>>," +
      "relatives:map<string,struct<first:string,middle:string,last:string>>>")
    checkAnswer(query2, Row("Susan", "Smith", "Doe") :: Nil)
  }

  test("SPARK-47230: an explode above an aggregate is not pruned through") {
    withDataSourceTable(orders, "orders") {
      val query = sql("select item.sku from (select id, first(items) as items from orders " +
        "group by id) lateral view explode(items) t1 as item")
      checkGeneratorScan(query, "struct<id:int,items:array<struct<qty:int,sku:string," +
        "parts:array<struct<pid:int,label:string,weight:double>>>>>")
      checkAnswer(query, Row("a") :: Row("b") :: Nil)
    }
  }

  test("SPARK-47230: an explode over a CTE selecting all columns") {
    withDataSourceTable(orders, "orders") {
      val query = sql("with c as (select * from orders) " +
        "select item.sku, item.qty from c lateral view outer explode(items) t1 as item")
      checkGeneratorScan(query, "struct<items:array<struct<qty:int,sku:string>>>")
      checkAnswer(query, Row("a", 1) :: Row("b", 2) :: Row(null, null) :: Nil)
    }
  }

  test("SPARK-47230: nested fields of exploded arrays in a streaming query") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      spark.createDataFrame(orders).write.format(dataSourceName).save(path)
      val schema = spark.read.format(dataSourceName).load(path).schema
      val stream = spark.readStream.schema(schema).format(dataSourceName).load(path)
        .selectExpr("explode_outer(items) AS item")
        .selectExpr("explode_outer(item.parts) AS part")
        .selectExpr("part.pid", "part.label")
      withTempView("spark_47230_stream") {
        val q = stream.writeStream.format("memory").queryName("spark_47230_stream").start()
        try {
          q.processAllAvailable()
          val scanSchemas = q.asInstanceOf[StreamingQueryWrapper].streamingQuery.lastExecution
            .executedPlan.collect { case s: FileSourceScanExec => s.requiredSchema }
          val expected = CatalystSqlParser.parseDataType(
            "struct<items:array<struct<parts:array<struct<pid:int,label:string>>>>>")
            .asInstanceOf[StructType]
          implicit val equality = schemaEquality
          assert(scanSchemas.size === 1)
          if (prunesThroughGenerators) assert(scanSchemas.head === expected)
          checkAnswer(spark.table("spark_47230_stream"),
            Row(1, "p1") :: Row(2, "p2") :: Row(null, null) :: Row(null, null) :: Nil)
        } finally {
          q.stop()
        }
      }
    }
  }

  test("SPARK-47230: a posexplode position named like a scan column") {
    withDataSourceTable(positioned, "positioned") {
      // `pos` below is both a struct column and the position of the posexplode; the generator
      // input that is not a field path reads the position, not the column
      val query = sql("select positioned.pos.a, t2.y from positioned " +
        "lateral view posexplode(items) t1 as pos, item " +
        "lateral view explode(array(t1.pos + item.x)) t2 as y")
      checkGeneratorScan(query, "struct<pos:struct<a:int>,items:array<struct<x:int>>>")
      checkAnswer(query, Row(1, 10) :: Row(1, 31) :: Nil)
    }
  }

  test("SPARK-47230: a posexplode position and a scan column of the same name") {
    withDataSourceTable(positioned, "positioned") {
      // the position `t1.pos` and the column `positioned.pos` are both read, with other types;
      // `items` is still narrowed (the column passes through the posexplode and is read whole)
      val query = sql("select t1.pos, item.x, item.y, positioned.pos is not null as f, " +
        "positioned.pos.a as pa from positioned lateral view posexplode(items) t1 as pos, item")
      checkGeneratorScan(query, "struct<pos:struct<a:int,b:int>,items:array<struct<x:int,y:int>>>")
      checkAnswer(query, Row(0, 10, 20, true, 1) :: Row(1, 30, 40, true, 1) :: Nil)
    }
  }

  test("SPARK-47230: map keys read above a generator keep the keys whole") {
    withDataSourceTable(keyedItems, "keyed_items") {
      val query = sql("select e.idx, map_keys(e.m).key from keyed_items " +
        "lateral view outer explode(items) g as e")
      checkGeneratorScan(query,
        "struct<items:array<struct<idx:int,m:map<struct<id:int,key:int,z:int>,string>>>>")
      checkAnswer(query, Row(4, Seq(23, 23)) :: Nil)

      val filtered = sql("select e.idx from keyed_items lateral view outer explode(items) g as e " +
        "where array_size(filter(map_keys(e.m).key, k -> k = 23)) > 1")
      checkAnswer(filtered, Row(4) :: Nil)
    }
  }

  test("SPARK-47230: ORC queries through generators read as before") {
    if (!prunesThroughGenerators) {
      withTempPath { dir =>
        val path = dir.getCanonicalPath
        // a nested TIMESTAMP next to the TIMESTAMP_NTZ that is read
        sql("select array(named_struct('a', TIMESTAMP '2024-01-02 01:02:03', " +
          "'b', TIMESTAMP_NTZ '2025-01-02 01:02:03', 'c', 22)) as items")
          .write.format(dataSourceName).save(s"$path/ts")
        // `_colN` field names make ORC map fields by position
        sql("select array(named_struct('a', 11, 'b', 22, 'c', 33)) as _col0")
          .write.format(dataSourceName).save(s"$path/positional")
        Seq("true", "false").foreach { vectorized =>
          withSQLConf(vectorizedReaderEnabledKey -> vectorized) {
            checkAnswer(
              spark.read.format(dataSourceName).load(s"$path/ts")
                .selectExpr("explode_outer(items) as e").selectExpr("e.b", "e.c"),
              Row(LocalDateTime.of(2025, 1, 2, 1, 2, 3), 22) :: Nil)
            checkAnswer(
              spark.read.format(dataSourceName).load(s"$path/positional")
                .selectExpr("explode_outer(_col0) as e").selectExpr("e.b", "e.c"),
              Row(22, 33) :: Nil)
          }
        }
      }
    }
  }

  test("SPARK-47230: an explode of map keys keeps the keys whole") {
    withDataSourceTable(keyedMaps, "keyed_maps") {
      // narrowed to `<key, z>`, both keys would be equal and a reader building the map (e.g. the
      // ORC row reader) would keep one of them
      val query = sql("select pos, e.key, e.z from keyed_maps " +
        "lateral view outer posexplode(map_keys(m)) v as pos, e")
      checkGeneratorScan(query, "struct<m:map<struct<id:int,key:int,z:int>,string>>")
      checkAnswer(query, Row(0, 23, 17) :: Row(1, 23, 17) :: Nil)
    }
  }

  test("SPARK-47230: an explode of a second scan column is not pruned through yet") {
    withDataSourceTable(twoArrays, "two_arrays") {
      // Not pruned through yet (follow-up): `a2` also passes through the lower explode as a
      // column, which reads it whole although only `x` and `y` of its elements are used
      val query = sql("select b.x, b.y from two_arrays " +
        "lateral view explode(a1) t1 as a lateral view explode(a2) t2 as b")
      checkGeneratorScan(query,
        "struct<a1:array<struct<a:int>>,a2:array<struct<x:int,y:int,z:string>>>")
      checkAnswer(query, Row(10, 20) :: Row(30, 40) :: Nil)
    }
  }

  test("SPARK-47230: size() rewritten in a generator chain with ANSI mode on") {
    withDataSourceTable(orders, "orders") {
      withSQLConf(SQLConf.ANSI_ENABLED.key -> "true") {
        // not outer: the inferred `size(...) > 0` filters read only the smallest fields
        val query1 = sql("select part.pid from orders " +
          "lateral view explode(items) t1 as item lateral view explode(item.parts) t2 as part")
        checkGeneratorScan(query1,
          "struct<items:array<struct<qty:int,parts:array<struct<pid:int>>>>>")
        checkAnswer(query1, Row(1) :: Row(2) :: Nil)

        // `size` of a null array is null under ANSI, with and without the rewrite
        val sizes = s"select item.sku, size(item.parts) $explodeOrderParts"
        val expected = withSQLConf(
            SQLConf.NESTED_SCHEMA_PRUNING_THROUGH_GENERATE_ENABLED.key -> "false") {
          sql(sizes).collect().toSeq
        }
        val query2 = sql(sizes)
        checkGeneratorScan(query2,
          "struct<items:array<struct<sku:string,parts:array<struct<pid:int>>>>>")
        checkAnswer(query2, expected)
        assert(expected.exists(_.isNullAt(1)))
      }
    }
  }

  test("SPARK-47230: a sorted generator input keeps the comparator's fields") {
    withDataSourceTable(rankings, "rankings") {
      // the default comparator orders the whole struct, `a` first
      val query1 = sql("select pos, item.b, item.c from rankings " +
        "lateral view outer posexplode(array_sort(items)) t as pos, item")
      checkGeneratorScan(query1, "struct<items:array<struct<a:int,b:int,c:int>>>")
      checkAnswer(query1, Row(0, 20, 200) :: Row(1, 10, 100) :: Row(null, null, null) :: Nil)

      // a comparator on one field still prunes the others
      val query2 = sql("select pos, item.c from rankings lateral view outer posexplode(" +
        "array_sort(items, (l, r) -> case when l.b < r.b then -1 when l.b > r.b then 1 " +
        "else 0 end)) t as pos, item")
      checkGeneratorScan(query2, "struct<items:array<struct<b:int,c:int>>>")
      checkAnswer(query2, Row(0, 100) :: Row(1, 200) :: Row(null, null) :: Nil)
    }
  }

  test("SPARK-47230: a filtered generator input keeps the predicate's fields") {
    withDataSourceTable(rankings, "rankings") {
      // the predicate compares the whole element
      val query1 = sql("select item.c from rankings lateral view outer explode(" +
        "filter(items, x -> x != named_struct('a', 2, 'b', 10, 'c', 100))) t as item")
      checkGeneratorScan(query1, "struct<items:array<struct<a:int,b:int,c:int>>>")
      checkAnswer(query1, Row(200) :: Row(null) :: Nil)

      // a predicate on one field still prunes the others
      val query2 = sql("select item.c from rankings " +
        "lateral view outer explode(filter(items, x -> x.a > 1)) t as item")
      checkGeneratorScan(query2, "struct<items:array<struct<a:int,c:int>>>")
      checkAnswer(query2, Row(100) :: Row(null) :: Nil)
    }
  }

  test("SPARK-47230: size() reads the array directly once the scan is narrowed") {
    withDataSourceTable(orders, "orders") {
      def sizeInputs(df: DataFrame): Seq[Expression] =
        df.queryExecution.optimizedPlan.flatMap(_.expressions.flatMap(_.collect {
          case s: Size => s.child
        }))
      def check(sqlText: String, expectedSchema: String): Unit = {
        val expected = withSQLConf(
            SQLConf.NESTED_SCHEMA_PRUNING_THROUGH_GENERATE_ENABLED.key -> "false") {
          sql(sqlText).collect().toSeq
        }
        val query = sql(sqlText)
        checkGeneratorScan(query, expectedSchema)
        assert(sizeInputs(query).nonEmpty)
        assert(!sizeInputs(query).exists(_.isInstanceOf[GetArrayStructFields]),
          query.queryExecution.optimizedPlan)
        checkAnswer(query, expected)
      }
      // the element is used whole, so nothing is pruned
      check("select item, size(item.parts) from orders " +
        "lateral view outer explode(items) t1 as item",
        "struct<items:array<struct<qty:int,sku:string," +
          "parts:array<struct<pid:int,label:string,weight:double>>>>>")
      // `parts` is narrowed to the field read for its length
      check("select item.sku, size(item.parts) from orders " +
        "lateral view outer explode(items) t1 as item",
        "struct<items:array<struct<sku:string,parts:array<struct<pid:int>>>>>")
    }
  }

  test("SPARK-47230: elements missing every field read keep their rows under the legacy flag") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      sql("select id, array(named_struct('n0', id), named_struct('n0', id), " +
        "named_struct('n0', id)) as items from range(2)")
        .write.format(dataSourceName).save(s"$path/p=1")
      sql("select id, array(named_struct('n0', id, 'n1', id, 'n2', id), " +
        "named_struct('n0', id, 'n1', id, 'n2', id)) as items from range(2, 4)")
        .write.format(dataSourceName).save(s"$path/p=2")
      withSQLConf(SQLConf.LEGACY_PARQUET_RETURN_NULL_STRUCT_IF_ALL_FIELDS_MISSING.key -> "true") {
        withTempView("t") {
          spark.read.option("mergeSchema", "true").format(dataSourceName).load(path)
            .createOrReplaceTempView("t")
          val query = "select id, e.n1, e.n2 from t lateral view outer explode(items) g as e"
          val expected = withSQLConf(
              SQLConf.NESTED_SCHEMA_PRUNING_THROUGH_GENERATE_ENABLED.key -> "false") {
            sql(query).collect().toSeq
          }
          assert(expected.size == 10)
          checkAnswer(sql(query), expected)
        }
      }
    }
  }

  test("SPARK-47230: sizes of an element without atomic fields read no wide struct") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      sql("select array(named_struct('big', named_struct('b1', 'x', 'b2', 'y'), " +
        "'parts', array(named_struct('pid', 1, 'label', 'p')), " +
        "'flag', named_struct('f', true))) as items from range(2)")
        .write.format(dataSourceName).save(path)
      withTempView("t") {
        spark.read.format(dataSourceName).load(path).createOrReplaceTempView("t")
        val count = sql("select count(*) from t lateral view explode(items) x as e")
        checkGeneratorScan(count, "struct<items:array<struct<flag:struct<f:boolean>>>>")
        checkAnswer(count, Row(2))
        val parts = sql("select e.parts from t lateral view explode(items) x as e")
        checkGeneratorScan(parts,
          "struct<items:array<struct<parts:array<struct<pid:int,label:string>>>>>")
        checkAnswer(parts, Seq.fill(2)(Row(Seq(Row(1, "p")))))
      }
    }
  }

  test("SPARK-47230: size() of nested arrays prunes the same on every run of the rule") {
    withTempPath { dir =>
      val path = dir.getCanonicalPath
      // the batch running the rule checks under testing that a second run changes nothing
      sql("select array(named_struct('a_s', 'a', 'bs', array(named_struct('b_s', 'b', " +
        "'cs', array(named_struct('c_s', 'c', 'ds', array(named_struct('d_s', 'd', " +
        "'es', array(named_struct('e_i', cast(id as int), 'e_j', 1, 'e_s', 'e'))))))))))" +
        " as as_ from range(3)").write.format(dataSourceName).save(path)
      withTempView("t") {
        spark.read.format(dataSourceName).load(path).createOrReplaceTempView("t")
        val query = "select size(a.bs), size(a.bs[0].cs), size(a.bs[0].cs[0].ds), " +
          "size(a.bs[0].cs[0].ds[0].es) from t lateral view outer explode(as_) t1 as a"
        checkAnswer(sql(query), Seq.fill(3)(Row(1, 1, 1, 1)))
      }
    }
  }

  testSchemaPruning("select ArrayTransform over nested fields of array of struct") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(transform(col("friends"), friend =>
        struct(
          friend.getField("first").as("first"),
          friend.getField("last").as("last"))))

    checkScan(query, "struct<friends:array<struct<first:string,last:string>>>")
    checkAnswer(query,
      Row(Array(Row("Susan", "Smith"))) ::
      Row(Array.empty[Row]) ::
      Nil)
  }

  testSchemaPruning("select ArrayTransform over deep nested fields of array of struct") {
    withDataSourceTable(teams, "teams") {
      val query = spark.table("teams")
        .select(transform(col("members"), member =>
          member.getField("company").getField("address")))

      checkScan(query, "struct<members:array<struct<company:struct<address:string>>>>")
      checkAnswer(query, Row(Array("123 Business Street")) :: Nil)
    }
  }

  testSchemaPruning("select ArrayTransform merging nested parent and child fields") {
    withDataSourceTable(teams, "teams") {
      val query = spark.table("teams")
        .select(transform(col("members"), member =>
          struct(
            member.getField("company").as("company"),
            member.getField("company").getField("address").as("address"))))

      checkScan(query, "struct<members:array<struct<company:struct<name:string,address:string>>>>")
      checkAnswer(query,
        Row(Array(Row(Row("abc", "123 Business Street"), "123 Business Street"))) :: Nil)
    }
  }

  testSchemaPruning("select ArrayTransform over nested array path with null elements") {
    withDataSourceTable(organizations, "organizations") {
      val query = spark.table("organizations")
        .select(transform(col("team.members"), member =>
          member.getField("company").getField("address")))

      checkScan(query,
        "struct<team:struct<members:array<struct<company:struct<address:string>>>>>")
      checkAnswer(query, Row(Array(null, null, "123 Business Street")) :: Nil)
    }
  }

  testSchemaPruning("select indexed ArrayTransform over nested fields of array of struct") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(transform(col("friends"), (friend, index) =>
        struct(friend.getField("last").as("last"), index.as("index"))))

    checkScan(query, "struct<friends:array<struct<last:string>>>")
    checkAnswer(query,
      Row(Array(Row("Smith", 0))) ::
      Row(Array.empty[Row]) ::
      Nil)
  }

  testSchemaPruning("select case-insensitive ArrayTransform nested field") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val query = spark.table("contacts")
        .where("p = 1")
        .select(transform(col("friends"), friend => friend.getField("LaSt")))

      checkScan(query, "struct<friends:array<struct<last:string>>>")
      checkAnswer(query,
        Row(Array("Smith")) ::
        Row(Array.empty[String]) ::
        Nil)
    }
  }

  testSchemaPruning("do not prune ArrayTransform when the whole element is used") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(transform(col("friends"), friend => friend))

    checkScan(query, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query,
      Row(Array(Row("Susan", "Z.", "Smith"))) ::
      Row(Array.empty[Row]) ::
      Nil)
  }

  testSchemaPruning("do not prune ArrayTransform when a nested field and whole element are used") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(transform(col("friends"), friend =>
        struct(friend.getField("first").as("first"), friend.as("friend"))))

    checkScan(query, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query,
      Row(Array(Row("Susan", Row("Susan", "Z.", "Smith")))) ::
      Row(Array.empty[Row]) ::
      Nil)
  }

  testSchemaPruning("select ArrayExists over nested fields of array of struct") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(org.apache.spark.sql.functions.exists(
        col("friends"), friend => friend.getField("last") === "Smith"))

    checkScan(query, "struct<friends:array<struct<last:string>>>")
    checkAnswer(query, Row(true) :: Row(false) :: Nil)
  }

  testSchemaPruning("select ArrayForAll over nested fields of array of struct") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(forall(col("friends"), friend => friend.getField("last") === "Smith"))

    checkScan(query, "struct<friends:array<struct<last:string>>>")
    checkAnswer(query, Row(true) :: Row(true) :: Nil)
  }

  testSchemaPruning("select nested field with ArrayExists predicate") {
    val query = spark.table("contacts")
      .where("p = 1")
      .where(org.apache.spark.sql.functions.exists(
        col("friends"), friend => friend.getField("last") === "Smith"))
      .select(col("friends").getField("first"))

    checkScan(query, "struct<friends:array<struct<first:string,last:string>>>")
    checkAnswer(query, Row(Array("Susan")) :: Nil)
  }

  testSchemaPruning("do not prune ArrayExists when the whole element is used") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(org.apache.spark.sql.functions.exists(col("friends"), friend => friend.isNotNull))

    checkScan(query, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query, Row(true) :: Row(false) :: Nil)
  }

  testSchemaPruning("do not prune ArrayForAll when the whole element is used") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(forall(col("friends"), friend => friend.isNotNull))

    checkScan(query, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query, Row(true) :: Row(true) :: Nil)
  }

  testSchemaPruning("select ArrayAggregate over nested fields of array of struct") {
    val query = spark.table("contacts")
      .where("p = 1")
      .selectExpr("aggregate(friends, name.middle, (acc, f) -> concat(acc, f.last), " +
        "acc -> concat(name.first, acc))")

    checkScan(query,
      "struct<name:struct<first:string,middle:string>,friends:array<struct<last:string>>>")
    checkAnswer(query, Row("JaneX.Smith") :: Row("JohnY.") :: Nil)
  }

  testSchemaPruning("do not prune ArrayAggregate when the whole element is used") {
    val query = spark.table("contacts")
      .where("p = 1")
      .selectExpr("aggregate(friends, '', (acc, f) -> concat(acc, to_json(f)))")

    checkScan(query, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query,
      Row("""{"first":"Susan","middle":"Z.","last":"Smith"}""") :: Row("") :: Nil)
  }

  testSchemaPruning("select nested field returned by ArrayFilter") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(org.apache.spark.sql.functions.filter(
        col("friends"), friend => friend.getField("last") === "Smith").getField("first"))

    checkScan(query, "struct<friends:array<struct<first:string,last:string>>>")
    checkAnswer(query,
      Row(Array("Susan")) ::
      Row(Array.empty[String]) ::
      Nil)
  }

  testSchemaPruning("do not prune ArrayFilter when the whole result is used") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(org.apache.spark.sql.functions.filter(
        col("friends"), friend => friend.getField("last") === "Smith"))

    checkScan(query, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query,
      Row(Array(Row("Susan", "Z.", "Smith"))) ::
      Row(Array.empty[Row]) ::
      Nil)
  }

  testSchemaPruning("select nested field returned by array functions under null checks") {
    val expressions = Seq(
      org.apache.spark.sql.functions.filter(
        col("friends"), friend => friend.getField("last") === "Smith")
        .getField("first").isNotNull,
      array_sort(col("friends"), (left, right) =>
        when(left.getField("last") < right.getField("last"), -1)
          .when(left.getField("last") > right.getField("last"), 1)
          .otherwise(0)).getField("first").isNull)

    expressions.foreach { expression =>
      val query = spark.table("contacts")
        .where("p = 1")
        .select(expression)

      checkScan(query, "struct<friends:array<struct<first:string,last:string>>>")
    }
  }

  testSchemaPruning("select nested field returned by ArraySort") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(array_sort(col("friends"), (left, right) =>
        when(left.getField("last") < right.getField("last"), -1)
          .when(left.getField("last") > right.getField("last"), 1)
          .otherwise(0)).getField("first"))

    checkScan(query, "struct<friends:array<struct<first:string,last:string>>>")
    checkAnswer(query,
      Row(Array("Susan")) ::
      Row(Array.empty[String]) ::
      Nil)
  }

  testSchemaPruning("do not prune default ArraySort when selecting a nested field") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(array_sort(col("friends")).getField("first"))

    checkScan(query, "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query,
      Row(Array("Susan")) ::
      Row(Array.empty[String]) ::
      Nil)
  }

  testSchemaPruning("select nested field returned by Array wrappers") {
    val queries = Seq(
      reverse(col("friends")).getField("first"),
      shuffle(col("friends")).getField("first"),
      slice(col("friends"), 1, 1).getField("first"))

    queries.foreach { expression =>
      val query = spark.table("contacts")
        .where("p = 1")
        .select(expression)

      checkScan(query, "struct<friends:array<struct<first:string>>>")
      checkAnswer(query,
        Row(Array("Susan")) ::
        Row(Array.empty[String]) ::
        Nil)
    }
  }

  testSchemaPruning("do not prune through Slice with non-foldable bounds") {
    val query = spark.table("contacts")
      .where("p = 1")
      .select(
        slice(col("friends"), col("employer.id") + 1, lit(1)).getField("first"),
        col("employer.company.name"))

    checkScan(query,
      "struct<friends:array<struct<first:string,middle:string,last:string>>," +
        "employer:struct<id:int,company:struct<name:string>>>")
    checkAnswer(query,
      Row(Array("Susan"), "abc") ::
      Row(Array.empty[String], null) ::
      Nil)
  }

  testSchemaPruning("select ArrayTransform over array-returning higher-order functions") {
    val expressions = Seq(
      transform(
        org.apache.spark.sql.functions.filter(
          col("friends"), friend => friend.getField("last") === "Smith"),
        friend => friend.getField("first")),
      transform(
        array_sort(col("friends"), (left, right) =>
          when(left.getField("last") < right.getField("last"), -1)
            .when(left.getField("last") > right.getField("last"), 1)
            .otherwise(0)),
        friend => friend.getField("first")))

    expressions.foreach { expression =>
      val query = spark.table("contacts")
        .where("p = 1")
        .select(expression)

      checkScan(query, "struct<friends:array<struct<first:string,last:string>>>")
      checkAnswer(query,
        Row(Array("Susan")) ::
        Row(Array.empty[String]) ::
        Nil)
    }
  }

  testSchemaPruning("select nested field returned by ArrayCompact with null elements") {
    withDataSourceTable(organizations, "organizations") {
      val query = spark.table("organizations")
        .select(array_compact(col("team.members")).getField("id"))

      checkScan(query, "struct<team:struct<members:array<struct<id:int>>>>")
      checkAnswer(query, Row(Array(1, 0)) :: Nil)
    }
  }

  testSchemaPruning("SPARK-34638: nested column prune on generator output") {
    val query1 = spark.table("contacts")
      .select(explode(col("friends")).as("friend"))
      .select("friend.first")
    checkScan(query1, "struct<friends:array<struct<first:string>>>")
    checkAnswer(query1, Row("Susan") :: Nil)

    val query2 = spark.table("contacts")
      .select(explode(col("friends")).as("friend"))
      .select("friend.first", "friend.middle")
    checkGeneratorScan(query2, "struct<friends:array<struct<first:string,middle:string>>>")
    checkAnswer(query2, Row("Susan", "Z.") :: Nil)

    val query3 = spark.table("contacts")
      .select(explode(col("friends")).as("friend"))
      .select("friend.first", "friend.middle", "friend")
    checkScan(query3,
      "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query3, Row("Susan", "Z.", Row("Susan", "Z.", "Smith")) :: Nil)
  }

  testSchemaPruning("SPARK-34638: nested column prune on generator output - case-sensitivity") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val query1 = spark.table("contacts")
        .select(explode(col("friends")).as("friend"))
        .select("friend.First")
      checkScan(query1, "struct<friends:array<struct<first:string>>>")
      checkAnswer(query1, Row("Susan") :: Nil)

      val query2 = spark.table("contacts")
        .select(explode(col("friends")).as("friend"))
        .select("friend.MIDDLE")
      checkScan(query2, "struct<friends:array<struct<middle:string>>>")
      checkAnswer(query2, Row("Z.") :: Nil)
    }
  }

  testSchemaPruning("SPARK-41961: nested schema pruning on table-valued generator functions") {
    val query1 = sql("select friend.first from contacts, lateral explode(friends) t(friend)")
    checkScan(query1, "struct<friends:array<struct<first:string>>>")
    checkAnswer(query1, Row("Susan") :: Nil)

    val query2 = sql(
      "select friend.first, friend.middle from contacts, lateral explode(friends) t(friend)")
    checkGeneratorScan(query2, "struct<friends:array<struct<first:string,middle:string>>>")
    checkAnswer(query2, Row("Susan", "Z.") :: Nil)

    val query3 = sql(
      """
        |select friend.first, friend.middle, friend
        |from contacts, lateral explode(friends) t(friend)
        |""".stripMargin)
    checkScan(query3,
      "struct<friends:array<struct<first:string,middle:string,last:string>>>")
    checkAnswer(query3, Row("Susan", "Z.", Row("Susan", "Z.", "Smith")) :: Nil)
  }

  testSchemaPruning("select one deep nested complex field after repartition") {
    val query = sql("select * from contacts")
      .repartition(100)
      .where("employer.company.address is not null")
      .selectExpr("employer.id as employer_id")
    checkScan(query,
      "struct<employer:struct<id:int,company:struct<address:string>>>")
    checkAnswer(query, Row(0) :: Nil)
  }

  testSchemaPruning("select one deep nested complex field after repartition by expression") {
    val query1 = sql("select * from contacts")
      .repartition(100, col("id"))
      .where("employer.company.address is not null")
      .selectExpr("employer.id as employer_id")
    checkScan(query1,
      "struct<id:int,employer:struct<id:int,company:struct<address:string>>>")
    checkAnswer(query1, Row(0) :: Nil)

    val query2 = sql("select * from contacts")
      .repartition(100, col("employer"))
      .where("employer.company.address is not null")
      .selectExpr("employer.id as employer_id")
    checkScan(query2,
      "struct<employer:struct<id:int,company:struct<name:string,address:string>>>")
    checkAnswer(query2, Row(0) :: Nil)

    val query3 = sql("select * from contacts")
      .repartition(100, col("employer.company"))
      .where("employer.company.address is not null")
      .selectExpr("employer.company as employer_company")
    checkScan(query3,
      "struct<employer:struct<company:struct<name:string,address:string>>>")
    checkAnswer(query3, Row(Row("abc", "123 Business Street")) :: Nil)

    val query4 = sql("select * from contacts")
      .repartition(100, col("employer.company.address"))
      .where("employer.company.address is not null")
      .selectExpr("employer.company.address as employer_company_addr")
    checkScan(query4,
      "struct<employer:struct<company:struct<address:string>>>")
    checkAnswer(query4, Row("123 Business Street") :: Nil)
  }

  testSchemaPruning("select one deep nested complex field after join") {
    val query1 = sql("select contacts.name.middle from contacts, departments where " +
        "contacts.id = departments.contactId")
    checkScan(query1,
      "struct<id:int,name:struct<middle:string>>",
    "struct<contactId:int>")
    checkAnswer(query1, Row("X.") :: Row("Y.") :: Nil)

    val query2 = sql("select contacts.name.middle from contacts, departments where " +
      "contacts.employer = departments.employer")
    checkScan(query2,
      "struct<name:struct<middle:string>," +
        "employer:struct<id:int,company:struct<name:string,address:string>>>",
      "struct<employer:struct<id:int,company:struct<name:string,address:string>>>")
    checkAnswer(query2, Row("X.") :: Row("Y.") :: Nil)

    val query3 = sql("select contacts.employer.company.name from contacts, departments where " +
      "contacts.employer = departments.employer")
    checkScan(query3,
      "struct<employer:struct<id:int,company:struct<name:string,address:string>>>",
      "struct<employer:struct<id:int,company:struct<name:string,address:string>>>")
    checkAnswer(query3, Row("abc") :: Row(null) :: Nil)
  }

  testSchemaPruning("select one deep nested complex field after outer join") {
    val query1 = sql("select departments.contactId, contacts.name.middle from departments " +
      "left outer join contacts on departments.contactId = contacts.id")
    checkScan(query1,
      "struct<contactId:int>",
      "struct<id:int,name:struct<middle:string>>")
    checkAnswer(query1, Row(0, "X.") :: Row(1, "Y.") :: Row(4, null) :: Nil)

    val query2 = sql("select contacts.name.first, departments.employer.company.name " +
      "from contacts right outer join departments on contacts.id = departments.contactId")
    checkScan(query2,
      "struct<id:int,name:struct<first:string>>",
      "struct<contactId:int,employer:struct<company:struct<name:string>>>")
    checkAnswer(query2,
      Row("Jane", "abc") ::
        Row("John", null) ::
        Row(null, null) :: Nil)
  }

  testSchemaPruning("select nested field in aggregation function of Aggregate") {
    val query1 = sql("select count(name.first) from contacts group by name.last")
    checkScan(query1, "struct<name:struct<first:string,last:string>>")
    checkAnswer(query1, Row(2) :: Row(2) :: Nil)

    val query2 = sql("select count(name.first), sum(pets) from contacts group by id")
    checkScan(query2, "struct<id:int,name:struct<first:string>,pets:int>")
    checkAnswer(query2, Row(1, 1) :: Row(1, null) :: Row(1, 3) :: Row(1, null) :: Nil)

    val query3 = sql("select count(name.first), first(name) from contacts group by id")
    checkScan(query3, "struct<id:int,name:struct<first:string,middle:string,last:string>>")
    checkAnswer(query3,
      Row(1, Row("Jane", "X.", "Doe")) ::
        Row(1, Row("Jim", null, "Jones")) ::
        Row(1, Row("John", "Y.", "Doe")) ::
        Row(1, Row("Janet", null, "Jones")) :: Nil)

    val query4 = sql("select count(name.first), sum(pets) from contacts group by name.last")
    checkScan(query4, "struct<name:struct<first:string,last:string>,pets:int>")
    checkAnswer(query4, Row(2, null) :: Row(2, 4) :: Nil)
  }

  testSchemaPruning("SPARK-57043: prune nested grouping field after collapsing count rollup") {
    val query = sql(
      """
        |SELECT id, SUM(cnt)
        |FROM (
        |  SELECT id, name.last, COUNT(*) AS cnt
        |  FROM contacts
        |  WHERE name.first IS NOT NULL
        |  GROUP BY id, name.last
        |)
        |GROUP BY id
        |""".stripMargin)
    checkScan(query, "struct<id:int,name:struct<first:string>>")
    checkAnswer(query.orderBy("id"), Row(0, 1L) :: Row(1, 1L) :: Row(2, 1L) :: Row(3, 1L) :: Nil)
  }

  testSchemaPruning("select nested field in window function") {
    val windowSql =
      """
        |with contact_rank as (
        |  select row_number() over (partition by address order by id desc) as rank,
        |  contacts.*
        |  from contacts
        |)
        |select name.first, rank from contact_rank
        |where name.first = 'Jane' AND rank = 1
        |""".stripMargin
    val query = sql(windowSql)
    checkScan(query, "struct<id:int,name:struct<first:string>,address:string>")
    checkAnswer(query, Row("Jane", 1) :: Nil)
  }

  testSchemaPruning("select nested field in window function and then order by") {
    val windowSql =
      """
        |with contact_rank as (
        |  select row_number() over (partition by address order by id desc) as rank,
        |  contacts.*
        |  from contacts
        |  order by name.last, name.first
        |)
        |select name.first, rank from contact_rank
        |""".stripMargin
    val query = sql(windowSql)
    checkScan(query, "struct<id:int,name:struct<first:string,last:string>,address:string>")
    checkAnswer(query,
      Row("Jane", 1) ::
        Row("John", 1) ::
        Row("Janet", 1) ::
        Row("Jim", 1) :: Nil)
  }

  testSchemaPruning("select nested field in Sort") {
    val query1 = sql("select name.first, name.last from contacts order by name.first, name.last")
    checkScan(query1, "struct<name:struct<first:string,last:string>>")
    checkAnswer(query1,
      Row("Jane", "Doe") ::
        Row("Janet", "Jones") ::
        Row("Jim", "Jones") ::
        Row("John", "Doe") :: Nil)

    withTempView("tmp_contacts") {
      // Create a repartitioned view because `SORT BY` is a local sort
      sql("select * from contacts").repartition(1).createOrReplaceTempView("tmp_contacts")
      val sortBySql =
        """
          |select name.first, name.last from tmp_contacts
          |sort by name.first, name.last
          |""".stripMargin
      val query2 = sql(sortBySql)
      checkScan(query2, "struct<name:struct<first:string,last:string>>")
      checkAnswer(query2,
        Row("Jane", "Doe") ::
          Row("Janet", "Jones") ::
          Row("Jim", "Jones") ::
          Row("John", "Doe") :: Nil)
    }
  }

  testSchemaPruning("select nested field in Expand") {
    import org.apache.spark.sql.catalyst.dsl.expressions._

    val query1 = Expand(
      Seq(
        Seq($"name.first", $"name.last"),
        Seq(Concat(Seq($"name.first", $"name.last")),
          Concat(Seq($"name.last", $"name.first")))
      ),
      Seq($"a".string, $"b".string),
      sql("select * from contacts").logicalPlan
    ).toDF()
    checkScan(query1, "struct<name:struct<first:string,last:string>>")
    checkAnswer(query1,
      Row("Jane", "Doe") ::
        Row("JaneDoe", "DoeJane") ::
        Row("John", "Doe") ::
        Row("JohnDoe", "DoeJohn") ::
        Row("Jim", "Jones") ::
        Row("JimJones", "JonesJim") ::
        Row("Janet", "Jones") ::
        Row("JanetJones", "JonesJanet") :: Nil)

    val name = StructType.fromDDL("first string, middle string, last string")
    val query2 = Expand(
      Seq(Seq($"name", $"name.last")),
      Seq($"a".struct(name), $"b".string),
      sql("select * from contacts").logicalPlan
    ).toDF()
    checkScan(query2, "struct<name:struct<first:string,middle:string,last:string>>")
    checkAnswer(query2,
      Row(Row("Jane", "X.", "Doe"), "Doe") ::
        Row(Row("John", "Y.", "Doe"), "Doe") ::
        Row(Row("Jim", null, "Jones"), "Jones") ::
        Row(Row("Janet", null, "Jones"), "Jones") ::Nil)
  }

  testSchemaPruning("SPARK-32163: nested pruning should work even with cosmetic variations") {
    withTempView("contact_alias") {
      sql("select * from contacts")
        .repartition(100, col("name.first"), col("name.last"))
        .selectExpr("name").createOrReplaceTempView("contact_alias")

      val query1 = sql("select name.first from contact_alias")
      checkScan(query1, "struct<name:struct<first:string,last:string>>")
      checkAnswer(query1, Row("Jane") :: Row("John") :: Row("Jim") :: Row("Janet") ::Nil)

      sql("select * from contacts")
        .select(explode(col("friends.first")), col("friends"))
        .createOrReplaceTempView("contact_alias")

      val query2 = sql("select friends.middle, col from contact_alias")
      checkScan(query2, "struct<friends:array<struct<first:string,middle:string>>>")
      checkAnswer(query2, Row(Array("Z."), "Susan") :: Nil)
    }
  }

  testSchemaPruning("SPARK-38918: nested schema pruning with correlated subqueries") {
    withContacts {
      withEmployees {
        val query = sql(
          """
            |select count(*)
            |from contacts c
            |where not exists (select null from employees e where e.name.first = c.name.first
            |  and e.employer.name = c.employer.company.name)
            |""".stripMargin)
        // TODO: SPARK-51381: Fix the schema pruning for nested columns
        checkScan(query,
          "struct<name:struct<first:string,middle:string,last:string>," +
            "employer:struct<id:int,company:struct<name:string,address:string>>>",
          "struct<name:struct<first:string,middle:string,last:string>," +
            "employer:struct<name:string,address:string>>")
        checkAnswer(query, Row(3))
      }
    }
  }

  testSchemaPruning("SPARK-51831: Column pruning with exists Join") {
    withContacts {
      val query = sql(
        """
          |select sum(t1.id) as sum_id
          |from contacts as t1
          |where exists(select * from contacts as t2 where t1.id == t2.id)
          |""".stripMargin)
      checkScan(query,
        "struct<id:int>",
        "struct<id:int>")
      checkAnswer(query, Row(6))
    }
  }

  protected def testSchemaPruning(testName: String)(testThunk: => Unit): Unit = {
    test(s"Spark vectorized reader - without partition data column - $testName") {
      withSQLConf(vectorizedReaderEnabledKey -> "true") {
        withContacts(testThunk)
      }
    }
    test(s"Spark vectorized reader - with partition data column - $testName") {
      withSQLConf(vectorizedReaderEnabledKey -> "true") {
        withContactsWithDataPartitionColumn(testThunk)
      }
    }

    test(s"Non-vectorized reader - without partition data column - $testName") {
      withSQLConf(vectorizedReaderEnabledKey -> "false") {
        withContacts(testThunk)
      }
    }
    test(s"Non-vectorized reader - with partition data column - $testName") {
      withSQLConf(vectorizedReaderEnabledKey-> "false") {
        withContactsWithDataPartitionColumn(testThunk)
      }
    }
  }

  private def withContacts(testThunk: => Unit): Unit = {
    withTempPath { dir =>
      val path = dir.getCanonicalPath

      makeDataSourceFile(contacts, new File(path + "/contacts/p=1"))
      makeDataSourceFile(briefContacts, new File(path + "/contacts/p=2"))
      makeDataSourceFile(departments, new File(path + "/departments"))

      // Providing user specified schema. Inferred schema from different data sources might
      // be different.
      val schema = "`id` INT,`name` STRUCT<`first`: STRING, `middle`: STRING, `last`: STRING>, " +
        "`address` STRING,`pets` INT,`friends` ARRAY<STRUCT<`first`: STRING, `middle`: STRING, " +
        "`last`: STRING>>,`relatives` MAP<STRING, STRUCT<`first`: STRING, `middle`: STRING, " +
        "`last`: STRING>>,`employer` STRUCT<`id`: INT, `company`: STRUCT<`name`: STRING, " +
        "`address`: STRING>>,`relations` MAP<STRUCT<`first`: STRING, `middle`: STRING, " +
        "`last`: STRING>,STRING>,`p` INT"
      spark.read.format(dataSourceName).schema(schema).load(path + "/contacts")
        .createOrReplaceTempView("contacts")

      val departmentSchema = "`depId` INT,`depName` STRING,`contactId` INT, " +
        "`employer` STRUCT<`id`: INT, `company`: STRUCT<`name`: STRING, `address`: STRING>>"
      spark.read.format(dataSourceName).schema(departmentSchema).load(path + "/departments")
        .createOrReplaceTempView("departments")

      testThunk
    }
  }

  private def withContactsWithDataPartitionColumn(testThunk: => Unit): Unit = {
    withTempPath { dir =>
      val path = dir.getCanonicalPath

      makeDataSourceFile(contactsWithDataPartitionColumn, new File(path + "/contacts/p=1"))
      makeDataSourceFile(briefContactsWithDataPartitionColumn, new File(path + "/contacts/p=2"))
      makeDataSourceFile(departments, new File(path + "/departments"))

      // Providing user specified schema. Inferred schema from different data sources might
      // be different.
      val schema = "`id` INT,`name` STRUCT<`first`: STRING, `middle`: STRING, `last`: STRING>, " +
        "`address` STRING,`pets` INT,`friends` ARRAY<STRUCT<`first`: STRING, `middle`: STRING, " +
        "`last`: STRING>>,`relatives` MAP<STRING, STRUCT<`first`: STRING, `middle`: STRING, " +
        "`last`: STRING>>,`employer` STRUCT<`id`: INT, `company`: STRUCT<`name`: STRING, " +
        "`address`: STRING>>,`relations` MAP<STRUCT<`first`: STRING, `middle`: STRING, " +
        "`last`: STRING>,STRING>,`p` INT"
      spark.read.format(dataSourceName).schema(schema).load(path + "/contacts")
        .createOrReplaceTempView("contacts")

      val departmentSchema = "`depId` INT,`depName` STRING,`contactId` INT, " +
        "`employer` STRUCT<`id`: INT, `company`: STRUCT<`name`: STRING, `address`: STRING>>"
      spark.read.format(dataSourceName).schema(departmentSchema).load(path + "/departments")
        .createOrReplaceTempView("departments")

      testThunk
    }
  }

  private def withEmployees(testThunk: => Unit): Unit = {
    withTempPath { dir =>
      val path = dir.getCanonicalPath

      makeDataSourceFile(employees, new File(path + "/employees"))

      // Providing user specified schema. Inferred schema from different data sources might
      // be different.
      val schema = "`id` INT,`name` STRUCT<`first`: STRING, `middle`: STRING, `last`: STRING>, " +
        "`employer` STRUCT<`name`: STRING, `address`: STRING>"
      spark.read.format(dataSourceName).schema(schema).load(path + "/employees")
        .createOrReplaceTempView("employees")

      testThunk
    }
  }

  case class MixedCaseColumn(a: String, B: Int)
  case class MixedCase(id: Int, CoL1: String, coL2: MixedCaseColumn)

  private val mixedCaseData =
    MixedCase(0, "r0c1", MixedCaseColumn("abc", 1)) ::
    MixedCase(1, "r1c1", MixedCaseColumn("123", 2)) ::
    Nil

  testExactCaseQueryPruning("select with exact column names") {
    val query = sql("select CoL1, coL2.B from mixedcase")
    checkScan(query, "struct<CoL1:string,coL2:struct<B:int>>")
    checkAnswer(query.orderBy("id"),
      Row("r0c1", 1) ::
      Row("r1c1", 2) ::
      Nil)
  }

  testMixedCaseQueryPruning("select with lowercase column names") {
    val query = sql("select col1, col2.b from mixedcase")
    checkScan(query, "struct<CoL1:string,coL2:struct<B:int>>")
    checkAnswer(query.orderBy("id"),
      Row("r0c1", 1) ::
      Row("r1c1", 2) ::
      Nil)
  }

  testMixedCaseQueryPruning("select with different-case column names") {
    val query = sql("select cOL1, cOl2.b from mixedcase")
    checkScan(query, "struct<CoL1:string,coL2:struct<B:int>>")
    checkAnswer(query.orderBy("id"),
      Row("r0c1", 1) ::
      Row("r1c1", 2) ::
      Nil)
  }

  testMixedCaseQueryPruning("filter with different-case column names") {
    val query = sql("select id from mixedcase where Col2.b = 2")
    checkScan(query, "struct<id:int,coL2:struct<B:int>>")
    checkAnswer(query.orderBy("id"), Row(1) :: Nil)
  }

  testMixedCaseQueryPruning("subquery filter with different-case column names") {
    withTempView("temp") {
      val spark = this.spark
      import spark.implicits._

      val df = Seq(2).toDF("col2")
      df.createOrReplaceTempView("temp")

      val query = sql("select id from mixedcase where Col2.b IN (select col2 from temp)")
      checkScan(query, "struct<id:int,coL2:struct<B:int>>")
      checkAnswer(query.orderBy("id"), Row(1) :: Nil)
    }
  }

  // Tests schema pruning for a query whose column and field names are exactly the same as the table
  // schema's column and field names. N.B. this implies that `testThunk` should pass using either a
  // case-sensitive or case-insensitive query parser
  private def testExactCaseQueryPruning(testName: String)(testThunk: => Unit): Unit = {
    test(s"Case-sensitive parser - mixed-case schema - $testName") {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
        withMixedCaseData(testThunk)
      }
    }
    testMixedCaseQueryPruning(testName)(testThunk)
  }

  // Tests schema pruning for a query whose column and field names may differ in case from the table
  // schema's column and field names
  private def testMixedCaseQueryPruning(testName: String)(testThunk: => Unit): Unit = {
    test(s"Case-insensitive parser - mixed-case schema - $testName") {
      withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
        withMixedCaseData(testThunk)
      }
    }
  }

  // Tests given test function with Spark vectorized reader and non-vectorized reader.
  private def withMixedCaseData(testThunk: => Unit): Unit = {
    withDataSourceTable(mixedCaseData, "mixedcase") {
      testThunk
    }
  }

  protected val schemaEquality = new Equality[StructType] {
    override def areEqual(a: StructType, b: Any): Boolean =
      b match {
        case otherType: StructType => DataTypeUtils.sameType(a, otherType)
        case _ => false
      }
  }

  /** Whether this format is pruned through generators; ORC is not yet. */
  protected def prunesThroughGenerators: Boolean = true

  /**
   * Checks the scan of a query that is pruned through generators. Formats that are not pruned
   * through them must scan the same as with pruning through generators disabled.
   */
  protected def checkGeneratorScan(df: DataFrame, expectedSchemaCatalogStrings: String*): Unit = {
    if (prunesThroughGenerators) {
      withSQLConf(SQLConf.NESTED_SCHEMA_PRUNING_THROUGH_GENERATE_ENABLED.key -> "true") {
        checkScan(df, expectedSchemaCatalogStrings: _*)
      }
    } else {
      def scanSchemata(plan: SparkPlan): Seq[StructType] = collect(plan) {
        case scan: FileSourceScanExec => scan.requiredSchema
        case scan: BatchScanExec if scan.scan.isInstanceOf[FileScan] =>
          scan.scan.asInstanceOf[FileScan].readDataSchema
      }
      val unpruned = withSQLConf(
          SQLConf.NESTED_SCHEMA_PRUNING_THROUGH_GENERATE_ENABLED.key -> "false") {
        scanSchemata(spark.sessionState.executePlan(df.queryExecution.logical).executedPlan)
      }
      assert(scanSchemata(df.queryExecution.executedPlan) === unpruned)
      df.collect()
    }
  }

  protected def checkScan(df: DataFrame, expectedSchemaCatalogStrings: String*): Unit = {
    checkScanSchemata(df, expectedSchemaCatalogStrings: _*)
    // We check here that we can execute the query without throwing an exception. The results
    // themselves are irrelevant, and should be checked elsewhere as needed
    df.collect()
  }

  protected def checkScanSchemata(df: DataFrame, expectedSchemaCatalogStrings: String*): Unit = {
    val fileSourceScanSchemata =
      collect(df.queryExecution.executedPlan) {
        case scan: FileSourceScanExec => scan.requiredSchema
      }
    assert(fileSourceScanSchemata.size === expectedSchemaCatalogStrings.size,
      s"Found ${fileSourceScanSchemata.size} file sources in dataframe, " +
        s"but expected $expectedSchemaCatalogStrings")
    fileSourceScanSchemata.zip(expectedSchemaCatalogStrings).foreach {
      case (scanSchema, expectedScanSchemaCatalogString) =>
        val expectedScanSchema = CatalystSqlParser.parseDataType(expectedScanSchemaCatalogString)
        implicit val equality = schemaEquality
        assert(scanSchema === expectedScanSchema)
    }
  }

  testSchemaPruning("SPARK-34963: extract case-insensitive struct field from array") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val query1 = spark.table("contacts")
        .select("friends.First", "friends.MiDDle")
      checkScan(query1, "struct<friends:array<struct<first:string,middle:string>>>")
      checkAnswer(query1,
        Row(Array.empty[String], Array.empty[String]) ::
          Row(Array("Susan"), Array("Z.")) ::
          Row(null, null) ::
          Row(null, null) :: Nil)

      val query2 = spark.table("contacts")
        .where("friends.First is not null")
        .select("friends.First", "friends.MiDDle")
      checkScan(query2, "struct<friends:array<struct<first:string,middle:string>>>")
      checkAnswer(query2,
        Row(Array.empty[String], Array.empty[String]) ::
          Row(Array("Susan"), Array("Z.")) :: Nil)
    }
  }

  testSchemaPruning("SPARK-34963: extract case-insensitive struct field from struct") {
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      val query1 = spark.table("contacts")
        .select("Name.First", "NAME.MiDDle")
      checkScan(query1, "struct<name:struct<first:string,middle:string>>")
      checkAnswer(query1,
        Row("Jane", "X.") ::
          Row("Janet", null) ::
          Row("Jim", null) ::
          Row("John", "Y.") :: Nil)

      val query2 = spark.table("contacts")
        .where("Name.MIDDLE is not null")
        .select("Name.First", "NAME.MiDDle")
      checkScan(query2, "struct<name:struct<first:string,middle:string>>")
      checkAnswer(query2,
        Row("Jane", "X.") ::
          Row("John", "Y.") :: Nil)
    }
  }

  test("SPARK-34638: queries should not fail on unsupported cases") {
    withTable("nested_array") {
      sql("select * from values array(array(named_struct('a', 1, 'b', 3), " +
        "named_struct('a', 2, 'b', 4))) T(items)").write.saveAsTable("nested_array")
      val query = sql("select d.a from (select explode(c) d from " +
        "(select explode(items) c from nested_array))")
      checkAnswer(query, Row(1) :: Row(2) :: Nil)
    }

    withTable("map") {
      sql("select * from values map(1, named_struct('a', 1, 'b', 3), " +
        "2, named_struct('a', 2, 'b', 4)) T(items)").write.saveAsTable("map")
      val query = sql("select d.a from (select explode(items) (c, d) from map)")
      checkAnswer(query, Row(1) :: Row(2) :: Nil)
    }
  }

  test("SPARK-36352: Spark should check result plan's output schema name") {
    withMixedCaseData {
      val query = sql("select cOL1, cOl2.B from mixedcase")
      assert(query.queryExecution.executedPlan.schema.catalogString ==
        "struct<cOL1:string,B:int>")
      checkAnswer(query.orderBy("id"),
        Row("r0c1", 1) ::
          Row("r1c1", 2) ::
          Nil)
    }
  }

  test("SPARK-37450: Prunes unnecessary fields from Explode for count aggregation") {
    import testImplicits._

    withTempView("table") {
      withTempPath { dir =>
        val path = dir.getCanonicalPath

        val jsonStr =
          """
            |{
            |  "items": [
            |  {"itemId": 1, "itemData": "a"},
            |  {"itemId": 2, "itemData": "b"}
            |]}
            |""".stripMargin
        val df = spark.read.json(Seq(jsonStr).toDS())
        makeDataSourceFile(df, new File(path))

        spark.read.format(dataSourceName).load(path)
          .createOrReplaceTempView("table")

        val read = spark.table("table")
        val query = read.select(explode($"items").as(Symbol("item"))).select(count($"*"))

        checkScan(query, "struct<items:array<struct<itemId:long>>>")
        checkAnswer(query, Row(2) :: Nil)
      }
    }
  }

  test("SPARK-37577: Fix ClassCastException: ArrayType cannot be cast to StructType") {
    import testImplicits._

    val schema = StructType(Seq(
      StructField("array", ArrayType(StructType(
        Seq(StructField("string", StringType, false),
          StructField("inner_array", ArrayType(StructType(
            Seq(StructField("inner_string", StringType, false))), true), false)
        )), false))
    ))

    val count = spark.createDataFrame(sparkContext.emptyRDD[Row], schema)
      .select(explode($"array").alias("element"))
      .select("element.*")
      .select(explode($"inner_array"))
      .count()
    assert(count == 0)
  }

  testSchemaPruning("SPARK-38977: schema pruning with correlated EXISTS subquery") {

    import testImplicits._

    withTempView("ids", "first_names") {
      val df1 = Seq(1, 2, 3).toDF("value")
      df1.createOrReplaceTempView("ids")

      val df2 = Seq("John", "Bob").toDF("value")
      df2.createOrReplaceTempView("first_names")

      val query = sql(
        """SELECT name FROM contacts c
          |WHERE
          |  EXISTS (SELECT 1 FROM ids i WHERE i.value = c.id)
          |  AND
          |  EXISTS (SELECT 1 FROM first_names n WHERE c.name.first = n.value)
          |""".stripMargin)

      checkScan(query, "struct<id:int,name:struct<first:string,middle:string,last:string>>")

      checkAnswer(query, Row(Row("John", "Y.", "Doe")) :: Nil)
    }
  }

  testSchemaPruning("SPARK-38977: schema pruning with correlated NOT EXISTS subquery") {

    import testImplicits._

    withTempView("ids", "first_names") {
      val df1 = Seq(1, 2, 3).toDF("value")
      df1.createOrReplaceTempView("ids")

      val df2 = Seq("John", "Bob").toDF("value")
      df2.createOrReplaceTempView("first_names")

      val query = sql(
        """SELECT name FROM contacts c
          |WHERE
          |  NOT EXISTS (SELECT 1 FROM ids i WHERE i.value = c.id)
          |  AND
          |  NOT EXISTS (SELECT 1 FROM first_names n WHERE c.name.first = n.value)
          |""".stripMargin)

      checkScan(query, "struct<id:int,name:struct<first:string,middle:string,last:string>>")

      checkAnswer(query, Row(Row("Jane", "X.", "Doe")) :: Nil)
    }
  }

  testSchemaPruning("SPARK-38977: schema pruning with correlated IN subquery") {

    import testImplicits._

    withTempView("ids", "first_names") {
      val df1 = Seq(1, 2, 3).toDF("value")
      df1.createOrReplaceTempView("ids")

      val df2 = Seq("John", "Bob").toDF("value")
      df2.createOrReplaceTempView("first_names")

      val query = sql(
        """SELECT name FROM contacts c
          |WHERE
          |  id IN (SELECT * FROM ids i WHERE c.pets > i.value)
          |  AND
          |  name.first IN (SELECT * FROM first_names n WHERE c.name.last < n.value)
          |""".stripMargin)

      checkScan(query,
        "struct<id:int,name:struct<first:string,middle:string,last:string>,pets:int>")

      checkAnswer(query, Row(Row("John", "Y.", "Doe")) :: Nil)
    }
  }

  testSchemaPruning("SPARK-38977: schema pruning with correlated NOT IN subquery") {

    import testImplicits._

    withTempView("ids", "first_names") {
      val df1 = Seq(1, 2, 3).toDF("value")
      df1.createOrReplaceTempView("ids")

      val df2 = Seq("John", "Janet", "Jim", "Bob").toDF("value")
      df2.createOrReplaceTempView("first_names")

      val query = sql(
        """SELECT name FROM contacts c
          |WHERE
          |  id NOT IN (SELECT * FROM ids i WHERE c.pets > i.value)
          |  AND
          |  name.first NOT IN (SELECT * FROM first_names n WHERE c.name.last > n.value)
          |""".stripMargin)

      checkScan(query,
        "struct<id:int,name:struct<first:string,middle:string,last:string>,pets:int>")

      checkAnswer(query, Row(Row("Jane", "X.", "Doe")) :: Nil)
    }
  }

  testSchemaPruning("SPARK-40033: Schema pruning support through element_at") {
    // nested struct fields inside array
    val query1 =
      sql("""
            |SELECT
            |element_at(friends, 1).first, element_at(friends, 1).last
            |FROM contacts WHERE id = 0
            |""".stripMargin)
    checkScan(query1, "struct<id:int,friends:array<struct<first:string,last:string>>>")
    checkAnswer(query1.orderBy("id"),
      Row("Susan", "Smith"))

    // nested struct fields inside map values
    val query2 =
      sql("""
            |SELECT
            |element_at(relatives, "brother").first, element_at(relatives, "brother").middle
            |FROM contacts WHERE id = 0
            |""".stripMargin)
    checkScan(query2, "struct<id:int,relatives:map<string,struct<first:string,middle:string>>>")
    checkAnswer(query2.orderBy("id"),
      Row("John", "Y."))
  }

  testSchemaPruning("SPARK-41017: column pruning through 2 filters") {
    import testImplicits._
    val query = spark.table("contacts").filter(rand() > 0.5).filter(rand() < 0.8)
      .select($"id", $"name.first")
    checkScan(query, "struct<id:int, name:struct<first:string>>")
  }

  testSchemaPruning("SPARK-42163: GetArrayItem and GetMapItem with non-foldable index") {
    // Technically, there's no reason that we can't support a non-foldable index, it's just tricky
    // with the existing pruning code. If we ever do support it, this test can be modified to check
    // for a narrower scan schema.
    val arrayQuery =
      sql("""
            |SELECT
            |employer.company, friends[employer.id].first
            |FROM contacts
            |""".stripMargin)
    checkScan(arrayQuery,
        """struct<friends:array<struct<first:string,middle:string,last:string>>,
          |employer:struct<id:int,company:struct<name:string,address:string>>>""".stripMargin)
    checkAnswer(arrayQuery,
      Row(Row("abc", "123 Business Street"), "Susan") ::
      Row(null, null) :: Row(null, null) :: Row(null, null) :: Nil)

    val mapQuery =
      sql("""
            |SELECT
            |employer.id, relatives[employer.company.name].first
            |FROM contacts
            |""".stripMargin)
    checkScan(mapQuery,
        """struct<relatives:map<string,struct<first:string,middle:string,last:string>>,
          |employer:struct<id:int,company:struct<name:string>>>""".stripMargin)
    checkAnswer(mapQuery, Row(0, null) :: Row(1, null) ::
      Row(null, null) :: Row(null, null) :: Nil)
  }
}
