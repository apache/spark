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

package org.apache.spark.sql.catalyst.optimizer

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.catalyst.SchemaPruningTest
import org.apache.spark.sql.catalyst.analysis.{SimpleAnalyzer, UnresolvedExtractValue}
import org.apache.spark.sql.catalyst.dsl.expressions._
import org.apache.spark.sql.catalyst.dsl.plans._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{Cross, Inner}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, FileType, IntegerType, StringType, StructField, StructType}

class NestedColumnAliasingSuite extends SchemaPruningTest {

  import NestedColumnAliasingSuite._

  object Optimize extends RuleExecutor[LogicalPlan] {
    val batches = Batch("Nested column pruning", FixedPoint(100),
      RewriteSizeOfArrayStruct,
      ColumnPruning,
      CollapseProject,
      RemoveNoopOperators) :: Nil
  }

  private val name = StructType.fromDDL("first string, middle string, last string")
  private val employer = StructType.fromDDL("id int, company struct<name:string, address:string>")
  private val contact = LocalRelation(
    $"id".int,
    $"name".struct(name),
    $"address".string,
    $"friends".array(name),
    Symbol("relatives").map(StringType, name),
    $"employer".struct(employer))

  test("Pushing a single nested field projection") {
    def testSingleFieldPushDown(op: LogicalPlan => LogicalPlan): Unit = {
      val middle = GetStructField($"name", 1, Some("middle"))
      val query = op(contact).select(middle).analyze
      val optimized = Optimize.execute(query)
      val expected = op(contact.select(middle)).analyze
      comparePlans(optimized, expected)
    }

    testSingleFieldPushDown((input: LogicalPlan) => input.limit(5))
    testSingleFieldPushDown((input: LogicalPlan) => input.repartition(1))
    testSingleFieldPushDown((input: LogicalPlan) => Sample(0.0, 0.6, false, 11L, input))
  }

  test("Pushing a single FileType field projection") {
    // A FILE counts its fields in totalFieldNum, so accessing one of them is pushed down like a
    // nested field of a struct.
    val fileRelation = LocalRelation(
      AttributeReference("id", IntegerType)(),
      AttributeReference("file_data", FileType.external)())

    def testFileTypeFieldPushDown(op: LogicalPlan => LogicalPlan): Unit = {
      val uri = GetStructField(fileRelation.output(1), FileType.URI_INDEX, Some("uri"))
      val query = op(fileRelation).select(uri).analyze
      val optimized = Optimize.execute(query)
      val expected = op(fileRelation.select(uri)).analyze
      comparePlans(optimized, expected)
    }

    testFileTypeFieldPushDown((input: LogicalPlan) => input.limit(5))
    testFileTypeFieldPushDown((input: LogicalPlan) => input.repartition(1))
  }

  test("A FileType field of a generator output is not pushed into the generator") {
    val files = AttributeReference("files", ArrayType(FileType.external))()
    val relation = LocalRelation(AttributeReference("id", IntegerType)(), files)
    val query = relation
      .generate(Explode(files), outputNames = Seq("f"))
      .select($"f".getField("uri"))
      .analyze
    val optimized = Optimize.execute(query)
    assert(optimized.resolved)
    assert(!optimized.expressions.exists(_.exists(_.isInstanceOf[GetArrayStructFields])))
    val expected = relation
      .select(files)
      .generate(Explode(files), unrequiredChildIndex = Seq(0), outputNames = Seq("f"))
      .select($"f".getField("uri"))
      .analyze
    comparePlans(optimized, expected)

    // The same holds for a FILE in a struct that the generator produces.
    val docs = AttributeReference("docs", ArrayType(
      StructType(Seq(StructField("f", FileType.external), StructField("n", IntegerType)))))()
    val docsQuery = LocalRelation(AttributeReference("id", IntegerType)(), docs)
      .generate(Explode(docs), outputNames = Seq("d"))
      .select($"d".getField("f").getField("uri"))
      .analyze
    val docsOptimized = Optimize.execute(docsQuery)
    assert(docsOptimized.resolved)
    assert(!docsOptimized.expressions.exists(_.exists(_.isInstanceOf[GetArrayStructFields])))

    // A read of another field of that struct is still pushed into the generator.
    val docsRelation = LocalRelation(AttributeReference("id", IntegerType)(), docs)
    val nQuery = docsRelation
      .generate(Explode(docs), outputNames = Seq("d"))
      .select($"d".getField("n"))
      .analyze
    val nOptimized = Optimize.execute(nQuery)
    val aliases = collectGeneratedAliases(nOptimized)
    val nExpected = docsRelation
      .select($"docs".getField("n").as(aliases(0)))
      .generate(Explode($"${aliases(0)}"), unrequiredChildIndex = Seq(0), outputNames = Seq("d"))
      .select($"d".as("d.n"))
      .analyze
    comparePlans(nOptimized, nExpected)
  }

  test("Pushing multiple nested field projection") {
    val first = GetStructField($"name", 0, Some("first"))
    val last = GetStructField($"name", 2, Some("last"))

    val query = contact
      .limit(5)
      .select($"id", first, last)
      .analyze

    val optimized = Optimize.execute(query)

    val expected = contact
      .select($"id", first, last)
      .limit(5)
      .analyze

    comparePlans(optimized, expected)
  }

  test("function with nested field inputs") {
    val first = GetStructField($"name", 0, Some("first"))
    val last = GetStructField($"name", 2, Some("last"))

    val query = contact
      .limit(5)
      .select($"id", ConcatWs(Seq(first, last)))
      .analyze

    val optimized = Optimize.execute(query)

    val aliases = collectGeneratedAliases(optimized)

    val expected = contact
      .select($"id", first.as(aliases(0)), last.as(aliases(1)))
      .limit(5)
      .select(
        $"id",
        ConcatWs(Seq($"${aliases(0)}", $"${aliases(1)}")).as("concat_ws(name.first, name.last)"))
      .analyze
    comparePlans(optimized, expected)
  }

  test("multi-level nested field") {
    val field1 = GetStructField(GetStructField($"employer", 1, Some("company")), 0, Some("name"))
    val field2 = GetStructField($"employer", 0, Some("id"))

    val query = contact
      .limit(5)
      .select(field1, field2)
      .analyze

    val optimized = Optimize.execute(query)

    val expected = contact
      .select(field1, field2)
      .limit(5)
      .analyze
    comparePlans(optimized, expected)
  }

  test("Push original case-sensitive names") {
    val first1 = GetStructField($"name", 0, Some("first"))
    val first2 = GetStructField($"name", 1, Some("FIRST"))

    val query = contact
      .limit(5)
      .select($"id", first1, first2)
      .analyze

    val optimized = Optimize.execute(query)

    val expected = contact
      .select($"id", first1, first2)
      .limit(5)
      .analyze

    comparePlans(optimized, expected)
  }

  test("Pushing a single nested field projection - negative") {
    val ops = Seq(
      (input: LogicalPlan) => input.distribute($"name")(1),
      (input: LogicalPlan) => input.orderBy($"name".asc),
      (input: LogicalPlan) => input.sortBy($"name".asc),
      (input: LogicalPlan) => input.union(input)
    )

    val queries = ops.map { op =>
      op(contact.select($"name"))
        .select(GetStructField($"name", 1, Some("middle")))
        .analyze
    }

    val optimizedQueries :+ optimizedUnion = queries.map(Optimize.execute)
    val expectedQueries = queries.init
    optimizedQueries.zip(expectedQueries).foreach { case (optimized, expected) =>
      comparePlans(optimized, expected)
    }
    val expectedUnion =
      contact.select($"name").union(contact.select($"name"))
        .select(GetStructField($"name", 1, Some("middle"))).analyze
    comparePlans(optimizedUnion, expectedUnion)
  }

  test("Pushing a single nested field projection through filters - negative") {
    val ops = Array(
      (input: LogicalPlan) => input.where($"name".isNotNull),
      (input: LogicalPlan) => input.where($"name.middle".isNotNull)
    )

    val queries = ops.map { op =>
      op(contact)
        .select(GetStructField($"name", 1, Some("middle")))
        .analyze
    }

    val optimizedQueries = queries.map(Optimize.execute)
    val expectedQueries = queries

    optimizedQueries.zip(expectedQueries).foreach { case (optimized, expected) =>
      comparePlans(optimized, expected)
    }
  }

  test("Do not optimize when parent field is used") {
    val query = contact
      .limit(5)
      .select($"id", GetStructField($"name", 0, Some("first")), $"name")
      .analyze

    val optimized = Optimize.execute(query)

    val expected = contact
      .select($"id", $"name")
      .limit(5)
      .select($"id", GetStructField($"name", 0, Some("first")), $"name")
      .analyze
    comparePlans(optimized, expected)
  }

  test("Some nested column means the whole structure") {
    val nestedRelation = LocalRelation($"a".struct($"b".struct($"c".int, $"d".int, $"e".int)))

    val query = nestedRelation
      .limit(5)
      .select(GetStructField($"a", 0, Some("b")))
      .analyze

    val optimized = Optimize.execute(query)

    comparePlans(optimized, query)
  }

  test("nested field pruning for getting struct field in array of struct") {
    val field1 = GetArrayStructFields(child = $"friends",
      field = StructField("first", StringType),
      ordinal = 0,
      numFields = 3,
      containsNull = true)
    val field2 = GetStructField($"employer", 0, Some("id"))

    val query = contact
      .limit(5)
      .select(field1, field2)
      .analyze

    val optimized = Optimize.execute(query)

    val expected = contact
      .select(field1, field2)
      .limit(5)
      .analyze
    comparePlans(optimized, expected)
  }

  test("SPARK-58735: size(array<struct>) prunes to a single element field") {
    def collectArrayStructFields(plan: LogicalPlan): Seq[GetArrayStructFields] =
      plan.flatMap(_.expressions.flatMap(_.collect { case g: GetArrayStructFields => g })).distinct

    // `size(friends)` should be rewritten to read only one field of the element struct,
    // so nested column pruning reads a single column instead of the whole `friends` struct.
    val query = contact.select(Size($"friends", legacySizeOfNull = false)).analyze
    val optimized = Optimize.execute(query)

    // The rewrite preserves the user-visible output name (`size(friends)`); only the read
    // schema changes.
    val expected = contact
      .select(Size(
        GetArrayStructFields($"friends",
          field = StructField("first", StringType),
          ordinal = 0,
          numFields = 3,
          containsNull = true),
        legacySizeOfNull = false).as("size(friends)"))
      .analyze
    comparePlans(optimized, expected)

    // Only the single (first, atomic) field is extracted.
    val extracted = collectArrayStructFields(optimized)
    assert(extracted.map(_.field.name) == Seq("first"),
      s"expected only `first` to be read, but got:\n$optimized")
  }

  test("SPARK-58735: size over array<primitive> / already-extracted field is not rewritten") {
    // `friends.first` is already a single-field extraction (array<string>). The rule must not
    // wrap it again (idempotence) and must not add any further extraction.
    val alreadyExtracted = GetArrayStructFields($"friends",
      field = StructField("first", StringType), ordinal = 0, numFields = 3, containsNull = true)
    val query = contact.select(Size(alreadyExtracted, legacySizeOfNull = false)).analyze
    val optimized = Optimize.execute(query)

    val expected = contact.select(Size(alreadyExtracted, legacySizeOfNull = false)).analyze
    comparePlans(optimized, expected)
  }

  test("nested field pruning for getting struct field in map") {
    val field1 = GetStructField(GetMapValue($"relatives", Literal("key")), 0, Some("first"))
    val field2 = GetArrayStructFields(child = MapValues($"relatives"),
      field = StructField("middle", StringType),
      ordinal = 1,
      numFields = 3,
      containsNull = true)

    val query = contact
      .limit(5)
      .select(field1, field2)
      .analyze

    val optimized = Optimize.execute(query)

    val expected = contact
      .select(field1, field2)
      .limit(5)
      .analyze
    comparePlans(optimized, expected)
  }

  test("SPARK-27633: Do not generate redundant aliases if parent nested field is aliased too") {
    val nestedRelation = LocalRelation($"a".struct($"b".struct($"c".int,
      $"d".struct($"f".int, $"g".int)), $"e".int))

    // `a.b`
    val first = $"a".getField("b")
    // `a.b.c` + 1
    val second = $"a".getField("b").getField("c") + Literal(1)
    // `a.b.d.f`
    val last = $"a".getField("b").getField("d").getField("f")

    val query = nestedRelation
      .limit(5)
      .select(first, second, last)
      .analyze

    val optimized = Optimize.execute(query)

    val aliases = collectGeneratedAliases(optimized)

    val expected = nestedRelation
      .select(first.as(aliases(0)))
      .limit(5)
      .select($"${aliases(0)}".as("a.b"),
        ($"${aliases(0)}".getField("c") + Literal(1)).as("(a.b.c + 1)"),
        $"${aliases(0)}".getField("d").getField("f").as("a.b.d.f"))
      .analyze

    comparePlans(optimized, expected)
  }

  test("Redundant nested fields are detected through cosmetic variations of their parents") {
    val a = $"a".struct(StructType.fromDDL("b struct<c: int, d: int>, e int"))
    // `a.b`, referenced many times below.
    val ab = GetStructField(a, 0, Some("b"))
    // `a.b` without the field name.
    val unnamedAb = GetStructField(a, 0, None)
    // `a.b.c` over the unnamed `a.b`.
    val abc = GetStructField(unnamedAb, 0, Some("c"))
    // `a.b.d` over a qualified `a`.
    val abd = GetStructField(
      GetStructField(a.withQualifier(Seq("t")), 0, Some("b")), 1, Some("d"))

    val attrToExtractValues = NestedColumnAliasing.getAttributeToExtractValues(
      Seq.fill(100)(ab) ++ Seq(unnamedAb, abc, abd), Seq.empty)

    assert(attrToExtractValues.keys.map(_.exprId).toSeq == Seq(a.exprId))
    assert(attrToExtractValues.values.toSeq == Seq(Seq(ab, unnamedAb)))
  }

  test("Nested fields are not redundant with non-deterministic parents") {
    // `getAttributeToExtractValues` only returns a column if its kept reads' leaf counts sum to
    // fewer than its own leaf count. The kept reads below sum to 5, so `e` through `h` pad `a` to
    // 6 leaves.
    val a = $"a".array(StructType.fromDDL("b struct<c: int, d: int>, e int, f int, g int, h int"))
    // `a[ordinal].b` and `a[ordinal].b.c`.
    def parentAndChild(ordinal: Expression): Seq[ExtractValue] = {
      val parent = GetStructField(GetArrayItem(a, ordinal), 0, Some("b"))
      Seq(parent, GetStructField(parent, 0, Some("c")))
    }

    val deterministicReadPair = parentAndChild(Literal(0))
    val nondeterministicReadPair = parentAndChild(Cast(Rand(Literal(0L)), IntegerType))
    // `a[rand].b` is non-deterministic, so `a[rand].b.c` is not redundant with it, while the
    // redundant deterministic `a[0].b.c` is still dropped.
    assert(
      NestedColumnAliasing.getAttributeToExtractValues(
        deterministicReadPair ++ nondeterministicReadPair,
        Seq.empty
      )
      .values
      .toSeq == Seq(deterministicReadPair.take(1) ++ nondeterministicReadPair)
    )
  }

  test("Nested field pruning for Project and Generate") {
    val query = contact
      .generate(Explode($"friends".getField("first")), outputNames = Seq("explode"))
      .select($"explode", $"friends".getField("middle"))
      .analyze
    val optimized = Optimize.execute(query)

    val aliases = collectGeneratedAliases(optimized)

    val expected = contact
      .select(
        $"friends".getField("middle").as(aliases(0)),
        $"friends".getField("first").as(aliases(1)))
      .generate(Explode($"${aliases(1)}"),
        unrequiredChildIndex = Seq(1),
        outputNames = Seq("explode"))
      .select($"explode", $"${aliases(0)}".as("friends.middle"))
      .analyze
    comparePlans(optimized, expected)
  }

  test("Nested field pruning for Generate") {
    val query = contact
      .generate(Explode($"friends".getField("first")), outputNames = Seq("explode"))
      .select($"explode")
      .analyze
    val optimized = Optimize.execute(query)

    val aliases = collectGeneratedAliases(optimized)

    val expected = contact
      .select($"friends".getField("first").as(aliases(0)))
      .generate(Explode($"${aliases(0)}"),
        unrequiredChildIndex = Seq(0),
        outputNames = Seq("explode"))
      .analyze
    comparePlans(optimized, expected)
  }

  test("Nested field pruning for Project and Generate: multiple-field case is not supported") {
    val companies = LocalRelation(
      $"id".int,
      $"employers".array(employer))

    val query = companies
      .generate(Explode($"employers".getField("company")), outputNames = Seq("company"))
      .select($"company".getField("name"), $"company".getField("address"))
      .analyze
    val optimized = Optimize.execute(query)

    val aliases = collectGeneratedAliases(optimized)

    val expected = companies
      .select($"employers".getField("company").as(aliases(0)))
      .generate(Explode($"${aliases(0)}"),
        unrequiredChildIndex = Seq(0),
        outputNames = Seq("company"))
      .select($"company".getField("name").as("company.name"),
        $"company".getField("address").as("company.address"))
      .analyze
    comparePlans(optimized, expected)
  }

  test("Nested field pruning for Generate: not prune on required child output") {
    val query = contact
      .generate(
        Explode($"friends".getField("first")),
        outputNames = Seq("explode"))
      .select($"explode", $"friends")
      .analyze
    val optimized = Optimize.execute(query)

    val expected = contact
      .select($"friends")
      .generate(Explode($"friends".getField("first")),
        outputNames = Seq("explode"))
      .select($"explode", $"friends")
      .analyze
    comparePlans(optimized, expected)
  }

  test("SPARK-62411: Nested field pruning for Project and Generate with UNNEST") {
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      val query = contact
        .generate(Unnest(Seq($"friends".getField("first")), withOrdinality = false),
          outputNames = Seq("unnest"))
        .select($"unnest", $"friends".getField("middle"))
        .analyze
      val optimized = Optimize.execute(query)

      val aliases = collectGeneratedAliases(optimized)

      val expected = contact
        .select(
          $"friends".getField("middle").as(aliases(0)),
          $"friends".getField("first").as(aliases(1)))
        .generate(Unnest(Seq($"${aliases(1)}"), withOrdinality = false),
          unrequiredChildIndex = Seq(1),
          outputNames = Seq("unnest"))
        .select($"unnest", $"${aliases(0)}".as("friends.middle"))
        .analyze
      comparePlans(optimized, expected)
    }
  }

  test("SPARK-62411: Nested field pruning of a struct read by UNNEST and above it") {
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      val document = LocalRelation(
        $"id".int,
        $"doc".struct(StructType.fromDDL("ts string, extra string, items array<int>")))
      val query = document
        .generate(Unnest(Seq($"doc".getField("items")), withOrdinality = false),
          outputNames = Seq("item"))
        .select($"id", $"doc".getField("ts"), $"item")
        .analyze
      val optimized = Optimize.execute(query)

      val aliases = collectGeneratedAliases(optimized)

      val expected = document
        .select(
          $"id",
          $"doc".getField("ts").as(aliases(0)),
          $"doc".getField("items").as(aliases(1)))
        .generate(Unnest(Seq($"${aliases(1)}"), withOrdinality = false),
          unrequiredChildIndex = Seq(2),
          outputNames = Seq("item"))
        .select($"id", $"${aliases(0)}".as("doc.ts"), $"item")
        .analyze
      comparePlans(optimized, expected)
    }
  }

  test("SPARK-62411: aliasing a struct keeps the unrequired child output of Generate") {
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      val relation = LocalRelation(
        $"doc".struct(StructType.fromDDL("a int, b int, c int, items array<int>")),
        $"arr".array(IntegerType))
      // `arr` is only read by the generator. Aliasing `doc` moves it from index 1 to 3.
      val query = relation
        .generate(Unnest(Seq($"doc".getField("items"), $"arr"), withOrdinality = false),
          unrequiredChildIndex = Seq(1),
          outputNames = Seq("x", "y"))
        .select($"doc".getField("a"), $"doc".getField("b"), $"x", $"y")
        .analyze
      // A single rewrite, since a later `ColumnPruning` run recomputes the index anyway.
      val rewritten = GeneratorNestedColumnAliasing.unapply(query).get

      val aliases = collectGeneratedAliases(rewritten)

      val expected = relation
        .select(
          $"doc".getField("a").as(aliases(0)),
          $"doc".getField("b").as(aliases(1)),
          $"doc".getField("items").as(aliases(2)),
          $"arr")
        .generate(Unnest(Seq($"${aliases(2)}", $"arr"), withOrdinality = false),
          unrequiredChildIndex = Seq(3),
          outputNames = Seq("x", "y"))
        .select($"${aliases(0)}".as("doc.a"), $"${aliases(1)}".as("doc.b"), $"x", $"y")
        .analyze
      comparePlans(rewritten, expected)
    }
  }

  test("SPARK-62411: aliasing an unrequired struct keeps all of its aliases unrequired") {
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      val relation = LocalRelation(
        $"doc".struct(StructType.fromDDL("a int, items array<int>, arr array<int>")),
        $"id".int)
      // `doc` is only read by the generator, so both of its aliases are unrequired.
      val query = relation
        .generate(
          Unnest(Seq($"doc".getField("items"), $"doc".getField("arr")), withOrdinality = false),
          unrequiredChildIndex = Seq(0),
          outputNames = Seq("x", "y"))
        .select($"id", $"x", $"y")
        .analyze
      val rewritten = GeneratorNestedColumnAliasing.unapply(query).get

      val aliases = collectGeneratedAliases(rewritten)

      val expected = relation
        .select(
          $"doc".getField("items").as(aliases(0)),
          $"doc".getField("arr").as(aliases(1)),
          $"id")
        .generate(Unnest(Seq($"${aliases(0)}", $"${aliases(1)}"), withOrdinality = false),
          unrequiredChildIndex = Seq(0, 1),
          outputNames = Seq("x", "y"))
        .select($"id", $"x", $"y")
        .analyze
      comparePlans(rewritten, expected)
    }
  }

  test("SPARK-62411: UNNEST keeps a struct whose extraction can fail or is nondeterministic") {
    val document = LocalRelation($"doc".struct(
      StructType.fromDDL("a array<struct<x: int, y: int>>, b string, items array<int>")))
    // Below the Generate, these would run once per input row instead of once per generated row.
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      Seq(Literal(1), Cast(Multiply(Rand(0), Literal(2.0)), IntegerType)).foreach { ordinal =>
        // A new plan for each run, as a rule skips the nodes it left unchanged in an earlier run.
        def query: LogicalPlan = document
          .generate(Unnest(Seq($"doc".getField("items")), withOrdinality = false),
            outputNames = Seq("item"))
          .select($"doc".getField("a").getItem(ordinal).getField("x"), $"item")
          .analyze
        val unpruned = withSQLConf(
            SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false",
            SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "false") {
          Optimize.execute(query)
        }
        comparePlans(Optimize.execute(query), unpruned)
      }
    }
  }

  test("SPARK-62411: UNNEST keeps a struct whose extraction in its argument can fail") {
    val document = LocalRelation($"id".int, $"doc".struct(
      StructType.fromDDL("a array<struct<items: array<int>, z: int>>, b string")))
    // Aliased below the Generate, the extraction could be pushed below a join.
    def generate(unrequiredChildIndex: Seq[Int]): LogicalPlan = document.generate(
      Unnest(Seq($"doc".getField("a").getItem(1).getField("items")), withOrdinality = false),
      unrequiredChildIndex = unrequiredChildIndex,
      outputNames = Seq("item"))
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      assert(GeneratorNestedColumnAliasing.unapply(generate(Seq(1)).analyze).isEmpty)
      val query = generate(Nil).select($"id", $"doc".getField("b"), $"item").analyze
      assert(GeneratorNestedColumnAliasing.unapply(query).isEmpty)
    }
  }

  test("SPARK-62411: UNNEST keeps only the struct whose extraction can fail") {
    val relation = LocalRelation(
      $"doc".struct(StructType.fromDDL("a array<struct<x: string, y: string>>, b string")),
      $"other".struct(StructType.fromDDL("ts string, extra string, items array<int>")))
    val x = $"doc".getField("a").getItem(1).getField("x")
    val ts = $"other".getField("ts")
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      // Once in separate expressions and once in one.
      Seq(Seq(x.as("x"), ts.as("ts")), Seq(Concat(Seq(x, ts)).as("xts"))).foreach { reads =>
        val query = relation
          .generate(Unnest(Seq($"other".getField("items")), withOrdinality = false),
            outputNames = Seq("item"))
          .select(reads :+ $"item": _*)
          .analyze
        val generate = Optimize.execute(query).collectFirst { case g: Generate => g }.get
        // `doc` is kept whole, while only `other.ts` is carried through the Generate.
        assert(generate.requiredChildOutput.map(_.name).toSet == Set("doc", "_extract_ts"),
          generate)
      }
    }
  }

  test("SPARK-62411: UNNEST is not pruned when the plan below reads beyond fields") {
    val a = LocalRelation($"k".int,
      $"arr".array(StructType.fromDDL("items array<int>, x int, y int")))
    val b = LocalRelation($"bk".int, $"bx".int)
    // The top generator reads the explode output `s`, whose array the join condition indexes.
    def query(condition: Expression, top: Expression => Generator): LogicalPlan = a
      .join(b, Inner, Some($"k" === $"bk" && condition))
      .generate(Explode($"arr"), outputNames = Seq("s"))
      .generate(top($"s".getField("items")), outputNames = Seq("item"))
      .select($"k", $"item")
      .analyze
    val unnest = (items: Expression) => Unnest(Seq(items), withOrdinality = false)
    val indexed = $"arr".getItem(1).getField("x") > $"bx"
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      assert(GeneratorNestedColumnAliasing.unapply(query($"bx" > 0, unnest)).nonEmpty)
      // A field read over an array of structs, like a struct field read, does not block it.
      val arrayField = Size($"arr".getField("x")) > $"bx"
      assert(GeneratorNestedColumnAliasing.unapply(query(arrayField, unnest)).nonEmpty)
      assert(GeneratorNestedColumnAliasing.unapply(query(indexed, unnest)).isEmpty)
      // Only UNNEST is checked for such a read below it.
      assert(GeneratorNestedColumnAliasing.unapply(query(indexed, Explode(_))).nonEmpty)
    }
  }

  test("SPARK-62411: other generators still alias a struct read through an array index") {
    val relation = LocalRelation($"doc".struct(StructType.fromDDL("a array<struct<x: int, " +
      "y: int>>, ts string, extra string, items array<struct<p: int, q: int>>")))
    val x = $"doc".getField("a").getItem(1).getField("x")
    withSQLConf(
        SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true",
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true") {
      Seq(
        relation.generate(Explode($"doc".getField("items")), outputNames = Seq("item"))
          .select(x, $"doc".getField("ts"), $"item"),
        // It reads every inline output, as otherwise ColumnPruning's case for unread Generate
        // outputs matches first on every pass and nested aliasing never runs.
        relation.generate(Inline($"doc".getField("items")), outputNames = Seq("p", "q"))
          .select(x, $"doc".getField("ts"), $"p", $"q")
      ).foreach { query =>
        val optimized = Optimize.execute(query.analyze)
        val generate = optimized.collectFirst { case g: Generate => g }.get
        // Unlike for UNNEST, `doc.a[1].x` is aliased below the Generate and `doc` is pruned.
        assert(collectGeneratedAliases(generate.child).contains("_extract_x"), optimized)
        assert(!generate.child.output.exists(_.name == "doc"), optimized)
      }
    }
  }

  test("SPARK-62411: UNNEST is not pruned when the plan below defines a column by an index") {
    val relation = LocalRelation($"k".int, $"doc".struct(
      StructType.fromDDL("a array<struct<items: array<int>, z: int>>, more array<int>")))
    // Later rules can merge the definition of `f` into the alias Project of a field of `f`.
    def plans(f: Expression): Seq[LogicalPlan] = {
      val below = relation.select($"k", $"doc".getField("more").as("m"), f.as("f"))
      Seq(
        below.generate(Unnest(Seq($"f".getField("items")), withOrdinality = false),
          unrequiredChildIndex = Seq(1, 2), outputNames = Seq("item")).analyze,
        below.generate(Unnest(Seq($"m"), withOrdinality = false), outputNames = Seq("item"))
          .select($"k", $"f".getField("z"), $"item").analyze)
    }
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      plans($"doc".getField("a").getItem(1)).foreach { plan =>
        assert(GeneratorNestedColumnAliasing.unapply(plan).isEmpty, plan)
      }
      // element_at is not an extractor, so later rules do not push it with the field reads.
      plans(ElementAt($"doc".getField("a"), Literal(2))).foreach { plan =>
        assert(GeneratorNestedColumnAliasing.unapply(plan).nonEmpty, plan)
      }
    }
  }

  test("SPARK-62411: UNNEST is not pruned when a subquery below it reads beyond fields") {
    val inner = LocalRelation($"doc".struct(
      StructType.fromDDL("a array<struct<items: array<int>, z: int>>")))
    // Later rules can inline the subquery and merge `f` into the alias Project of `f.items`.
    def query(f: Expression): LogicalPlan = LocalRelation($"k".int)
      .select($"k", ScalarSubquery(inner.select(f.as("f")).analyze).as("f"))
      .generate(Unnest(Seq($"f".getField("items")), withOrdinality = false),
        outputNames = Seq("item"))
      .select($"k", $"item")
      .analyze
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      val indexed = query($"doc".getField("a").getItem(1))
      assert(GeneratorNestedColumnAliasing.unapply(indexed).isEmpty, indexed)
      val elementAt = query(ElementAt($"doc".getField("a"), Literal(2)))
      assert(GeneratorNestedColumnAliasing.unapply(elementAt).nonEmpty, elementAt)
    }
  }

  test("SPARK-62411: UNNEST prunes a struct read through element_at or an index of a column") {
    val relation = LocalRelation($"id".int, $"doc".struct(StructType.fromDDL(
      "a array<struct<x: int, items: array<int>>>, b string, items array<int>")))
    val a = $"doc".getField("a")
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      Seq(a.getItem($"id"), ElementAt(a, Literal(2))).foreach { element =>
        Seq(
          // Read after the UNNEST.
          relation.generate(Unnest(Seq($"doc".getField("items")), withOrdinality = false),
              outputNames = Seq("item"))
            .select(element.getField("x"), $"item"),
          // Read in the UNNEST argument.
          relation.generate(Unnest(Seq(element.getField("items")), withOrdinality = false),
              outputNames = Seq("item"))
            .select($"doc".getField("b"), $"item")
        ).foreach { query =>
          val optimized = Optimize.execute(query.analyze)
          val generate = optimized.collectFirst { case g: Generate => g }.get
          // Only `doc.a` is extracted; the index or element_at runs where it did.
          assert(collectGeneratedAliases(generate.child).contains("_extract_a"), optimized)
          assert(!generate.child.output.exists(_.name == "doc"), optimized)
        }
      }
    }
  }

  test("SPARK-62411: UNNEST is not pruned when a failing struct below can merge with a read") {
    val a = LocalRelation($"k".int, $"doc".struct(StructType.fromDDL(
      "a array<struct<s: struct<items: array<int>, z: int>, t: int>>, more array<int>")))
    val element = ElementAt($"doc".getField("a"), Literal(2))
    def unnest(items: Expression): Unnest = Unnest(Seq(items), withOrdinality = false)
    // Later rules merge `f` into a read of two field levels, which they then push whole, below a
    // join or filter.
    def plans(below: LogicalPlan): Seq[LogicalPlan] = Seq(
      below.select($"k", element.as("f"))
        .generate(unnest($"f".getField("s").getField("items")), outputNames = Seq("item"))
        .select($"k", $"item"),
      below.select($"k", element.as("f"))
        .generate(unnest($"f".getField("s").getField("items")), unrequiredChildIndex = Seq(1),
          outputNames = Seq("item")),
      below.select($"k", element.getField("s").as("f"))
        .generate(unnest($"f".getField("items")), outputNames = Seq("item"))
        .select($"k", $"item"),
      below.select($"doc".getField("more").as("m"), element.as("f"))
        .generate(unnest($"m"), outputNames = Seq("item"))
        .select($"f".getField("s").getField("z"), $"item")
    ).map(_.analyze)
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      val join = a.join(LocalRelation($"bk".int), Inner, Some($"k" === $"bk"))
      (plans(join) ++ plans(a.where($"k" > 0))).foreach { plan =>
        assert(GeneratorNestedColumnAliasing.unapply(plan).isEmpty, plan)
      }
      // With no operator below that drops rows, the merged read runs on the same rows.
      plans(a).foreach { plan =>
        assert(GeneratorNestedColumnAliasing.unapply(plan).nonEmpty, plan)
      }
      // A single field read over element_at stays split at it.
      val single = join.select($"doc".getField("more").as("m"), element.as("f"))
        .generate(unnest($"m"), outputNames = Seq("item"))
        .select($"f".getField("s"), $"item")
        .analyze
      assert(GeneratorNestedColumnAliasing.unapply(single).nonEmpty, single)
    }
  }

  test("SPARK-62411: UNNEST checks each way a failing struct below can reach a read") {
    val elementType = StructType.fromDDL("s struct<items: array<int>, z: int>, t int")
    val e = elementType.simpleString
    val a = LocalRelation($"k".int, $"doc".struct(StructType.fromDDL(s"a array<$e>, " +
      s"aa array<array<$e>>, ms array<map<int, struct<x: int, y: int>>>, " +
      "mk array<map<struct<x: int, y: int>, int>>, more array<int>")))
    val element = ElementAt($"doc".getField("a"), Literal(2))
    val elements = ElementAt($"doc".getField("aa"), Literal(2))
    val map = ElementAt($"doc".getField("ms"), Literal(1))
    def unnest(items: Expression): Unnest = Unnest(Seq(items), withOrdinality = false)
    def over(below: LogicalPlan, items: Expression): LogicalPlan =
      below.generate(unnest(items), outputNames = Seq("item")).select($"item").analyze
    def explode(child: LogicalPlan, input: Expression, outer: Boolean = false): LogicalPlan =
      child.generate(Explode(input), outer = outer, outputNames = Seq("e"))
    val items = $"f".getField("s").getField("items")
    val join = a.join(LocalRelation($"bk".int), Inner, Some($"k" === $"bk"))
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "true") {
      // Each operator that drops rows, alone below the UNNEST.
      Seq[LogicalPlan => LogicalPlan](
        _.sample(0.0, 0.5, withReplacement = false, 1L),
        _.globalLimit(1),
        _.localLimit(1),
        _.offset(1),
        explode(_, $"doc".getField("more")),
        _.select($"doc", ScalarSubquery(LocalRelation($"x".int)).as("x"))
      ).map(op => over(op(a).select(element.as("f")), items)).foreach { plan =>
        assert(GeneratorNestedColumnAliasing.unapply(plan).isEmpty, plan)
      }
      Seq(
        // A generator input, read two field levels deep.
        over(explode(join, elements), $"e".getField("s").getField("items")),
        // A field read in a subquery plan.
        over(LocalRelation($"k".int).select(
          ScalarSubquery(join.select(element.getField("s").as("f")).analyze).as("f")),
          $"f".getField("items")),
        // map_values, map_keys or a field read over an array of structs.
        over(join.select($"doc", MapValues(map).as("v")), $"doc".getField("more")),
        over(join.select($"doc", MapKeys(ElementAt($"doc".getField("mk"), Literal(1))).as("v")),
          $"doc".getField("more")),
        over(join.select($"doc", elements.getField("t").as("v")), $"doc".getField("more")),
        // A field read over map_values after the UNNEST.
        join.select($"doc", map.as("m"))
          .generate(unnest($"doc".getField("more")), outputNames = Seq("item"))
          .select(MapValues($"m").getField("x"), $"item").analyze,
        // A field read in a separate Project, through a rename, a generator or a union.
        over(join.select(element.as("f")).select($"f".as("g")).select($"g".getField("s").as("f")),
          $"f".getField("items")),
        over(explode(join, elements).select($"e".getField("s").as("f")), $"f".getField("items")),
        over(LocalRelation($"f".struct(elementType))
          .union(join.select(element.as("f"))).select($"f".getField("s").as("h")),
          $"h".getField("items"))
      ).foreach { plan =>
        assert(GeneratorNestedColumnAliasing.unapply(plan).isEmpty, plan)
      }
      Seq(
        // An outer generator keeps every row.
        over(explode(a, $"doc".getField("more"), outer = true).select(element.as("f")), items),
        // A field read in a separate Project with no operator below that drops rows.
        over(a.select(element.as("f")).select($"f".getField("s").as("h")), $"h".getField("items")),
        // A single field read through a rename stays split at element_at.
        join.select($"doc", element.as("f")).select($"doc", $"f".as("h"))
          .generate(unnest($"doc".getField("more")), outputNames = Seq("item"))
          .select($"h".getField("t"), $"item").analyze
      ).foreach { plan =>
        assert(GeneratorNestedColumnAliasing.unapply(plan).nonEmpty, plan)
      }
    }
  }

  test("SPARK-62411: UNNEST is not pruned with pruneNestedFieldsThroughUnnest off") {
    val document = LocalRelation(
      $"id".int,
      $"doc".struct(StructType.fromDDL("ts string, extra string, items array<int>")))
    def query(generator: Generator): LogicalPlan = document
      .generate(generator, outputNames = Seq("item"))
      .select($"id", $"doc".getField("ts"), $"item")
      .analyze
    // A new plan for each run, as a rule skips the nodes it left unchanged in an earlier run.
    def unnest: LogicalPlan = query(Unnest(Seq($"doc".getField("items")), withOrdinality = false))
    val unpruned = withSQLConf(
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "false",
        SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "false") {
      Optimize.execute(unnest)
    }
    withSQLConf(SQLConf.PRUNE_NESTED_FIELDS_THROUGH_UNNEST.key -> "false") {
      comparePlans(Optimize.execute(unnest), unpruned)
      val explode = Optimize.execute(query(Explode($"doc".getField("items"))))
      assert(collectGeneratedAliases(explode).nonEmpty, explode)
    }
  }

  test("Nested field pruning through RepartitionByExpression") {
    val query1 = contact
      .distribute($"id")(1)
      .select($"name.middle")
      .analyze
    val optimized1 = Optimize.execute(query1)

    val aliases1 = collectGeneratedAliases(optimized1)

    val expected1 = contact
      .select($"id", $"name".getField("middle").as(aliases1(0)))
      .distribute($"id")(1)
      .select($"${aliases1(0)}".as("middle"))
      .analyze
    comparePlans(optimized1, expected1)

    val query2 = contact
      .distribute($"name.middle")(1)
      .select($"name.middle")
      .analyze
    val optimized2 = Optimize.execute(query2)

    val aliases2 = collectGeneratedAliases(optimized2)

    val expected2 = contact
      .select($"name".getField("middle").as(aliases2(0)))
      .distribute($"${aliases2(0)}")(1)
      .select($"${aliases2(0)}".as("middle"))
      .analyze
    comparePlans(optimized2, expected2)

    val query3 = contact
      .select($"name")
      .distribute($"name")(1)
      .select($"name.middle")
      .analyze
    val optimized3 = Optimize.execute(query3)

    comparePlans(optimized3, query3)
  }

  test("Nested field pruning through Join") {
    val department = LocalRelation(
      $"depID".int,
      $"personID".string)

    val query1 = contact.join(department, condition = Some($"id" === $"depID"))
      .select($"name.middle")
      .analyze
    val optimized1 = Optimize.execute(query1)

    val aliases1 = collectGeneratedAliases(optimized1)

    val expected1 = contact.select($"id", $"name".getField("middle").as(aliases1(0)))
      .join(department.select($"depID"), condition = Some($"id" === $"depID"))
      .select($"${aliases1(0)}".as("middle"))
      .analyze
    comparePlans(optimized1, expected1)

    val query2 = contact.join(department, condition = Some($"name.middle" === $"personID"))
      .select($"name.first")
      .analyze
    val optimized2 = Optimize.execute(query2)

    val aliases2 = collectGeneratedAliases(optimized2)

    val expected2 = contact.select(
      $"name".getField("first").as(aliases2(0)),
      $"name".getField("middle").as(aliases2(1)))
      .join(department.select($"personID"), condition = Some($"${aliases2(1)}" === $"personID"))
      .select($"${aliases2(0)}".as("first"))
      .analyze
    comparePlans(optimized2, expected2)

    val contact2 = LocalRelation($"name2".struct(name))
    val query3 = contact.select($"name")
      .join(contact2, condition = Some($"name" === $"name2"))
      .select($"name.first")
      .analyze
    val optimized3 = Optimize.execute(query3)
    comparePlans(optimized3, query3)
  }

  test("Nested field pruning for Aggregate") {
    def runTest(basePlan: LogicalPlan => LogicalPlan): Unit = {
      val query1 = basePlan(contact).groupBy($"id")(first($"name.first").as("first")).analyze
      val optimized1 = Optimize.execute(query1)
      val aliases1 = collectGeneratedAliases(optimized1)

      val expected1 = basePlan(
        contact
        .select($"id", $"name".getField("first").as(aliases1(0)))
      ).groupBy($"id")(first($"${aliases1(0)}").as("first")).analyze
      comparePlans(optimized1, expected1)

      val query2 = basePlan(contact).groupBy($"name.last")(first($"name.first").as("first")).analyze
      val optimized2 = Optimize.execute(query2)
      val aliases2 = collectGeneratedAliases(optimized2)

      val expected2 = basePlan(
        contact
        .select($"name".getField("last").as(aliases2(0)), $"name".getField("first").as(aliases2(1)))
      ).groupBy($"${aliases2(0)}")(first($"${aliases2(1)}").as("first")).analyze
      comparePlans(optimized2, expected2)
    }

    Seq(
      (plan: LogicalPlan) => plan,
      (plan: LogicalPlan) => plan.limit(100),
      (plan: LogicalPlan) => plan.repartition(100),
      (plan: LogicalPlan) => Sample(0.0, 0.6, false, 11L, plan)).foreach {  base =>
      runTest(base)
    }

    val query3 = contact.groupBy($"id")(first($"name"), first($"name.first").as("first")).analyze
    val optimized3 = Optimize.execute(query3)
    val expected3 = contact.select($"id", $"name")
      .groupBy($"id")(first($"name"), first($"name.first").as("first")).analyze
    comparePlans(optimized3, expected3)
  }

  test("Nested field pruning for Window") {
    val spec = windowSpec($"address" :: Nil, $"id".asc :: Nil, UnspecifiedFrame)
    val winExpr = windowExpr(RowNumber(), spec)
    val query = contact
      .select($"name.first", winExpr.as("window"))
      .orderBy($"name.last".asc)
      .analyze
    val optimized = Optimize.execute(query)
    val aliases = collectGeneratedAliases(optimized)
    val expected = contact
      .select($"name.first", $"address", $"id", $"name.last".as(aliases(1)))
      .window(Seq(winExpr.as("window")), Seq($"address"), Seq($"id".asc))
      .select($"first", $"window", $"${aliases(1)}".as(aliases(0)))
      .orderBy($"${aliases(0)}".asc)
      .select($"first", $"window")
      .analyze
    comparePlans(optimized, expected)
  }

  test("Nested field pruning for Filter with other supported operators") {
    val spec = windowSpec($"address" :: Nil, $"id".asc :: Nil, UnspecifiedFrame)
    val winExpr = windowExpr(RowNumber(), spec)
    val query1 = contact.select($"name.first", winExpr.as("window"))
      .where($"window" === 1 && $"name.first" === "a")
      .analyze
    val optimized1 = Optimize.execute(query1)
    val aliases1 = collectGeneratedAliases(optimized1)
    val expected1 = contact
      .select($"name.first", $"address", $"id", $"name.first".as(aliases1(1)))
      .window(Seq(winExpr.as("window")), Seq($"address"), Seq($"id".asc))
      .select($"first", $"${aliases1(1)}".as(aliases1(0)), $"window")
      .where($"window" === 1 && $"${aliases1(0)}" === "a")
      .select($"first", $"window")
      .analyze
    comparePlans(optimized1, expected1)

    val query2 = contact.sortBy($"name.first".asc)
      .where($"name.first" === "a")
      .select($"name.first")
      .analyze
    val optimized2 = Optimize.execute(query2)
    val aliases2 = collectGeneratedAliases(optimized2)
    val expected2 = contact
      .select($"name.first".as(aliases2(1)))
      .sortBy($"${aliases2(1)}".asc)
      .select($"${aliases2(1)}".as(aliases2(0)))
      .where($"${aliases2(0)}" === "a")
      .select($"${aliases2(0)}".as("first"))
      .analyze
    comparePlans(optimized2, expected2)

    val query3 = contact.distribute($"name.first")(100)
      .where($"name.first" === "a")
      .select($"name.first")
      .analyze
    val optimized3 = Optimize.execute(query3)
    val aliases3 = collectGeneratedAliases(optimized3)
    val expected3 = contact
      .select($"name.first".as(aliases3(1)))
      .distribute($"${aliases3(1)}")(100)
      .select($"${aliases3(1)}".as(aliases3(0)))
      .where($"${aliases3(0)}" === "a")
      .select($"${aliases3(0)}".as("first"))
      .analyze
    comparePlans(optimized3, expected3)

    val department = LocalRelation(
      $"depID".int,
      $"personID".string)
    val query4 = contact.join(department, condition = Some($"id" === $"depID"))
      .where($"name.first" === "a")
      .select($"name.first")
      .analyze
    val optimized4 = Optimize.execute(query4)
    val aliases4 = collectGeneratedAliases(optimized4)
    val expected4 = contact
      .select($"id", $"name.first".as(aliases4(1)))
      .join(department.select($"depID"), condition = Some($"id" === $"depID"))
      .select($"${aliases4(1)}".as(aliases4(0)))
      .where($"${aliases4(0)}" === "a")
      .select($"${aliases4(0)}".as("first"))
      .analyze
    comparePlans(optimized4, expected4)

    def runTest(basePlan: LogicalPlan => LogicalPlan): Unit = {
      val query = basePlan(contact)
        .where($"name.first" === "a")
        .select($"name.first")
        .analyze
      val optimized = Optimize.execute(query)
      val aliases = collectGeneratedAliases(optimized)
      val expected = basePlan(contact
        .select($"name.first".as(aliases(0))))
        .where($"${aliases(0)}" === "a")
        .select($"${aliases(0)}".as("first"))
        .analyze
      comparePlans(optimized, expected)
    }
    Seq(
      (plan: LogicalPlan) => plan.limit(100),
      (plan: LogicalPlan) => plan.repartition(100),
      (plan: LogicalPlan) => Sample(0.0, 0.6, false, 11L, plan)).foreach {  base =>
        runTest(base)
      }
  }

  test("Nested field pruning for Sort") {
    val query1 = contact.select($"name.first", $"name.last")
      .sortBy($"name.first".asc, $"name.last".asc)
      .analyze
    val optimized1 = Optimize.execute(query1)
    val aliases1 = collectGeneratedAliases(optimized1)
    val expected1 = contact
      .select($"name.first",
        $"name.last",
        $"name.first".as(aliases1(0)),
        $"name.last".as(aliases1(1)))
      .sortBy($"${aliases1(0)}".asc, $"${aliases1(1)}".asc)
      .select($"first", $"last")
      .analyze
    comparePlans(optimized1, expected1)

    val query2 = contact.select($"name.first", $"name.last")
      .orderBy($"name.first".asc, $"name.last".asc)
      .analyze
    val optimized2 = Optimize.execute(query2)
    val aliases2 = collectGeneratedAliases(optimized2)
    val expected2 = contact
      .select($"name.first",
        $"name.last",
        $"name.first".as(aliases2(0)),
        $"name.last".as(aliases2(1)))
      .orderBy($"${aliases2(0)}".asc, $"${aliases2(1)}".asc)
      .select($"first", $"last")
      .analyze
    comparePlans(optimized2, expected2)
  }

  test("Nested field pruning for Expand") {
    def runTest(basePlan: LogicalPlan => LogicalPlan): Unit = {
      val query1 = Expand(
        Seq(
          Seq($"name.first", $"name.middle"),
          Seq(ConcatWs(Seq($"name.first", $"name.middle")),
            ConcatWs(Seq($"name.middle", $"name.first")))
        ),
        Seq($"a".string, $"b".string),
        basePlan(contact)
      ).analyze
      val optimized1 = Optimize.execute(query1)
      val aliases1 = collectGeneratedAliases(optimized1)

      val expected1 = Expand(
        Seq(
          Seq($"${aliases1(0)}", $"${aliases1(1)}"),
          Seq(ConcatWs(Seq($"${aliases1(0)}", $"${aliases1(1)}")),
            ConcatWs(Seq($"${aliases1(1)}", $"${aliases1(0)}")))
        ),
        Seq($"a".string, $"b".string),
        basePlan(contact.select(
          $"name".getField("first").as(aliases1(0)),
          $"name".getField("middle").as(aliases1(1))))
      ).analyze
      comparePlans(optimized1, expected1)
    }

    Seq(
      (plan: LogicalPlan) => plan,
      (plan: LogicalPlan) => plan.limit(100),
      (plan: LogicalPlan) => plan.repartition(100),
      (plan: LogicalPlan) => Sample(0.0, 0.6, false, 11L, plan)).foreach {  base =>
      runTest(base)
    }

    val query2 = Expand(
      Seq(
        Seq($"name", $"name.middle"),
        Seq($"name", ConcatWs(Seq($"name.middle", $"name.first")))
      ),
      Seq($"a".string, $"b".string),
      contact
    ).analyze
    val optimized2 = Optimize.execute(query2)
    val expected2 = Expand(
      Seq(
        Seq($"name", $"name.middle"),
        Seq($"name", ConcatWs(Seq($"name.middle", $"name.first")))
      ),
      Seq($"a".string, $"b".string),
      contact.select($"name")
    ).analyze
    comparePlans(optimized2, expected2)
  }

  test("SPARK-34638: nested column prune on generator output for one field") {
    val companies = LocalRelation(
      $"id".int,
      $"employers".array(employer))

    val query = companies
      .generate(Explode($"employers".getField("company")), outputNames = Seq("company"))
      .select($"company".getField("name"))
      .analyze
    val optimized = Optimize.execute(query)

    val aliases = collectGeneratedAliases(optimized)

    val expected = companies
      .select($"employers".getField("company").getField("name").as(aliases(0)))
      .generate(Explode($"${aliases(0)}"),
        unrequiredChildIndex = Seq(0),
        outputNames = Seq("company"))
      .select($"company".as("company.name"))
      .analyze
    comparePlans(optimized, expected)
  }

  test("SPARK-35636: do not push lambda key out of lambda function") {
    val rel = LocalRelation(
      Symbol("kvs").map(StringType, new StructType().add("v1", IntegerType)),
      $"keys".array(StringType))
    val key = UnresolvedNamedLambdaVariable("key" :: Nil)
    val lambda = LambdaFunction($"kvs".getItem(key).getField("v1"), key :: Nil)
    val query = rel
      .limit(5)
      .select($"keys", $"kvs")
      .limit(5)
      .select(ArrayTransform($"keys", lambda).as("a"))
      .analyze
    val optimized = Optimize.execute(query)
    comparePlans(optimized, query)
  }

  test("SPARK-35636: do not push down extract value in higher order " +
    "function that references both sides of a join") {
    val left = LocalRelation(Symbol("kvs").map(StringType, new StructType().add("v1", IntegerType)))
    val right = LocalRelation($"keys".array(StringType))
    val key = UnresolvedNamedLambdaVariable("key" :: Nil)
    val lambda = LambdaFunction($"kvs".getItem(key).getField("v1"), key :: Nil)
    val query = left
      .join(right, Cross, None)
      .select(ArrayTransform($"keys", lambda).as("a"))
      .analyze
    val optimized = Optimize.execute(query)
    comparePlans(optimized, query)
  }

  test("SPARK-35972: NestedColumnAliasing should consider semantic equality") {
    val dataType = new StructType()
      .add(StructField("itemid", StringType))
      .add(StructField("search_params", StructType(Seq(
        StructField("col1", StringType),
        StructField("col2", StringType)
      ))))
    val relation = LocalRelation($"struct_data".struct(dataType))
    val plan = relation
      .repartition(100)
      .select(
        GetStructField($"struct_data", 1, None).as("value"),
        $"struct_data.search_params.col1".as("col1"),
        $"struct_data.search_params.col2".as("col2")).analyze
    val query = Optimize.execute(plan)
    val optimized = relation
      .select(GetStructField($"struct_data", 1, None).as("_extract_search_params"))
      .repartition(100)
      .select(
        $"_extract_search_params".as("value"),
        $"_extract_search_params.col1".as("col1"),
        $"_extract_search_params.col2".as("col2")).analyze
    comparePlans(optimized, query)
  }

  test("SPARK-36677: NestedColumnAliasing should not push down aggregate functions into " +
    "projections") {
    val nestedRelation = LocalRelation(
      $"a".struct(
        $"c".struct(
          $"e".string),
        $"d".string),
      $"b".string)

    val plan = nestedRelation
      .select($"a", $"b")
      .groupBy($"b")(max($"a").getField("c").getField("e"))
      .analyze

    val optimized = Optimize.execute(plan)

    // The plan should not contain aggregation functions inside the projection
    SimpleAnalyzer.checkAnalysis(optimized)

    val expected = nestedRelation
      .groupBy($"b")(max($"a").getField("c").getField("e"))
      .analyze

    comparePlans(optimized, expected)
  }

  test("SPARK-37904: Improve rebalance in NestedColumnAliasing") {
    // alias nested columns through rebalance
    val plan1 = contact.rebalance($"id").select($"name.first").analyze
    val optimized1 = Optimize.execute(plan1)
    val expected1 = contact.select($"id", $"name.first".as("_extract_first"))
      .rebalance($"id").select($"_extract_first".as("first")).analyze
    comparePlans(optimized1, expected1)

    // also alias rebalance nested columns
    val plan2 = contact.rebalance($"name.first").select($"name.first").analyze
    val optimized2 = Optimize.execute(plan2)
    val expected2 = contact.select($"name.first".as("_extract_first"))
      .rebalance($"_extract_first".as("first")).select($"_extract_first".as("first")).analyze
    comparePlans(optimized2, expected2)

    // do not alias nested columns if its child contains root reference
    val plan3 = contact.rebalance($"name").select($"name.first").analyze
    val optimized3 = Optimize.execute(plan3)
    val expected3 = contact.select($"name").rebalance($"name").select($"name.first").analyze
    comparePlans(optimized3, expected3)
  }

  test("SPARK-38530: Do not push down nested ExtractValues with other expressions") {
    val inputType = StructType.fromDDL(
      "a int, b struct<c: array<int>, c2: int>")
    val simpleStruct = StructType.fromDDL(
      "b struct<c: struct<d: int, e: int>, c2 int>"
    )
    val input = LocalRelation(
      Symbol("id").int,
      Symbol("col1").array(ArrayType(inputType)))

    val query = input
      .generate(Explode(Symbol("col1")))
      .select(
        UnresolvedExtractValue(
          UnresolvedExtractValue(
            CaseWhen(Seq((Symbol("col").getField("a") === 1,
              Literal.default(simpleStruct)))),
            Literal("b")),
          Literal("c")).as("result"))
      .analyze
    val optimized = Optimize.execute(query)

    val aliases = collectGeneratedAliases(optimized)

    // Only the inner-most col.a should be pushed down.
    val expected = input
      .select(Symbol("col1").getField("a").as(aliases(0)))
      .generate(Explode($"${aliases(0)}"), unrequiredChildIndex = Seq(0))
      .select(UnresolvedExtractValue(UnresolvedExtractValue(
        CaseWhen(Seq((Symbol("col") === 1,
          Literal.default(simpleStruct)))), Literal("b")), Literal("c")).as("result"))
      .analyze

    comparePlans(optimized, expected)
  }

  test("SPARK-38529: GeneratorNestedColumnAliasing does not pushdown for non-Explode") {
    val employer = StructType.fromDDL("id int, company struct<name:string, address:string>")
    val input = LocalRelation(
      Symbol("col1").int,
      Symbol("col2").array(
        ArrayType(StructType.fromDDL("field1 struct<col1: int, col2: int>, field2 int")))
    )
    val plan = input.generate(
      Inline(Symbol("col2"))).select(Symbol("field1").getField("col1")).analyze
    val optimized = GeneratorNestedColumnAliasing.unapply(plan)
    // The plan is expected to be unchanged.
    comparePlans(plan, RemoveNoopOperators.apply(optimized.get))
  }

  test("SPARK-48428: Do not pushdown when attr is used in expression with mutliple references") {
    val query = contact
      .limit(5)
      .select(
        GetStructField(GetStructField(CreateStruct(Seq($"id", $"employer")), 1), 0),
        $"employer.id")
      .analyze

    val optimized = Optimize.execute(query)

    val expected = contact
      .select($"id", $"employer")
      .limit(5)
      .select(
        GetStructField(GetStructField(CreateStruct(Seq($"id", $"employer")), 1), 0),
        $"employer.id")
      .analyze

    comparePlans(optimized, expected)
  }
}

object NestedColumnAliasingSuite {
  def collectGeneratedAliases(query: LogicalPlan): ArrayBuffer[String] = {
    val aliases = ArrayBuffer[String]()
    query.transformAllExpressions {
      case a @ Alias(_, name) if name.startsWith("_extract_") =>
        aliases += name
        a
    }
    aliases
  }
}
