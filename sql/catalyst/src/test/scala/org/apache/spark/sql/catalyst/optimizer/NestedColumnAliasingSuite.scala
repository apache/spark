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
import org.apache.spark.sql.catalyst.plans.Cross
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{ArrayType, BinaryType, BooleanType, FileType, IntegerType,
  MapType, SqlObjectType, StringType, StructField, StructType}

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

  test("A field read of a FILE that a generator produces is not pushed into the generator") {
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
  }

  test("A FILE or another field of a struct that a generator produces is pushed") {
    val docs = AttributeReference("docs", ArrayType(
      StructType(Seq(StructField("f", FileType.external), StructField("n", IntegerType)))))()
    val docsRelation = LocalRelation(AttributeReference("id", IntegerType)(), docs)
    // The whole FILE is read, and pushed into the generator as it is.
    val wholeQuery = docsRelation
      .generate(Explode(docs), outputNames = Seq("d"))
      .select($"d".getField("f"))
      .analyze
    val wholeOptimized = Optimize.execute(wholeQuery)
    val wholeAliases = collectGeneratedAliases(wholeOptimized)
    val wholeExpected = docsRelation
      .select($"docs".getField("f").as(wholeAliases(0)))
      .generate(Explode($"${wholeAliases(0)}"), unrequiredChildIndex = Seq(0),
        outputNames = Seq("d"))
      .select($"d".as("d.f"))
      .analyze
    comparePlans(wholeOptimized, wholeExpected)

    // A read of another field of that struct is still pushed into the generator.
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

  test("SPARK-62158: OBJECT fields in generator nested column aliasing") {
    val objType = SqlObjectType(Array(
      StructField("a", IntegerType),
      StructField("b", StringType)))
    val docs = AttributeReference("docs", ArrayType(StructType(Seq(
      StructField("name", StringType),
      StructField("o", objType),
      StructField("os", ArrayType(objType)),
      StructField("n", IntegerType)))))()
    val relation = LocalRelation(AttributeReference("id", IntegerType)(), docs)

    // `d.o.a` pushes `d.o` into the generator and reads `a` above it.
    val query = relation
      .generate(Explode(docs), outputNames = Seq("d"))
      .select($"d".getField("o").getField("a"))
      .analyze
    val optimized = Optimize.execute(query)
    assert(optimized.resolved)
    val aliases = collectGeneratedAliases(optimized)
    val expected = relation
      .select($"docs".getField("o").as(aliases(0)))
      .generate(Explode($"${aliases(0)}"), unrequiredChildIndex = Seq(0), outputNames = Seq("d"))
      .select($"d".getField("a").as("d.o.a"))
      .analyze
    comparePlans(optimized, expected)

    // `d.os[0].a` pushes `d.os` into the generator.
    val arrQuery = relation
      .generate(Explode(docs), outputNames = Seq("d"))
      .select($"d".getField("os").getItem(0).getField("a"))
      .analyze
    val arrOptimized = Optimize.execute(arrQuery)
    assert(arrOptimized.resolved)
    val arrAliases = collectGeneratedAliases(arrOptimized)
    val arrExpected = relation
      .select($"docs".getField("os").as(arrAliases(0)))
      .generate(Explode($"${arrAliases(0)}"), unrequiredChildIndex = Seq(0),
        outputNames = Seq("d"))
      .select($"d".getItem(0).getField("a").as("d.os[0].a"))
      .analyze
    comparePlans(arrOptimized, arrExpected)

    // A direct ARRAY<OBJECT> element is not pushed into.
    val objs = AttributeReference("objs", ArrayType(objType))()
    val directRel = LocalRelation(AttributeReference("id", IntegerType)(), objs)
    val directQuery = directRel
      .generate(Explode(objs), outputNames = Seq("e"))
      .select($"e".getField("a"))
      .analyze
    val directOptimized = Optimize.execute(directQuery)
    assert(directOptimized.resolved)
    val directExpected = directRel
      .select($"objs")
      .generate(Explode($"objs"), unrequiredChildIndex = Seq(0), outputNames = Seq("e"))
      .select($"e".getField("a"))
      .analyze
    comparePlans(directOptimized, directExpected)

    // An outside OBJECT field read next to a pushed generator field aliases outObj.a and pushes n.
    val outsideObj = AttributeReference("outObj", objType)()
    val mixedRel = LocalRelation(outsideObj, docs)
    val mixedQuery = mixedRel
      .generate(Explode(docs), outputNames = Seq("d"))
      .select($"d".getField("n"), $"outObj".getField("a"))
      .analyze
    val mixedOptimized = Optimize.execute(mixedQuery)
    assert(mixedOptimized.resolved)
    val mixedAliases = collectGeneratedAliases(mixedOptimized)
    val mixedExpected = mixedRel
      .select(
        $"outObj".getField("a").as(mixedAliases(0)),
        $"docs".getField("n").as(mixedAliases(1)))
      .generate(Explode($"${mixedAliases(1)}"), unrequiredChildIndex = Seq(1),
        outputNames = Seq("d"))
      .select($"d".as("d.n"), $"${mixedAliases(0)}".as("outObj.a"))
      .analyze
    comparePlans(mixedOptimized, mixedExpected)

    // Reading a nested struct field inside an OBJECT attribute (`d.o.s.x`) pushes `d.o`.
    val nestedStruct = StructType(Seq(
      StructField("p", IntegerType),
      StructField("x", IntegerType)))
    val objWithStruct = SqlObjectType(Array(
      StructField("s", nestedStruct),
      StructField("extra", IntegerType)))
    val nestedDocs = AttributeReference("docs", ArrayType(StructType(Seq(
      StructField("o", objWithStruct),
      StructField("n", IntegerType)))))()
    val nestedRel = LocalRelation(AttributeReference("id", IntegerType)(), nestedDocs)
    val nestedQuery = nestedRel
      .generate(Explode(nestedDocs), outputNames = Seq("d"))
      .select($"d".getField("o").getField("s").getField("x"))
      .analyze
    val nestedOptimized = Optimize.execute(nestedQuery)
    assert(nestedOptimized.resolved)
    val nestedAliases = collectGeneratedAliases(nestedOptimized)
    val nestedExpected = nestedRel
      .select($"docs".getField("o").as(nestedAliases(0)))
      .generate(Explode($"${nestedAliases(0)}"), unrequiredChildIndex = Seq(0),
        outputNames = Seq("d"))
      .select($"d".getField("s").getField("x").as("d.o.s.x"))
      .analyze
    comparePlans(nestedOptimized, nestedExpected)
  }

  test("SPARK-63537: fields of an array of OBJECT in generator nested column aliasing") {
    val objType = SqlObjectType(Array(
      StructField("a", IntegerType),
      StructField("b", StringType)))
    val docs = AttributeReference("docs", ArrayType(StructType(Seq(
      StructField("os", ArrayType(objType)),
      StructField("n", IntegerType)))))()
    val relation = LocalRelation(AttributeReference("id", IntegerType)(), docs)

    // `d.os.a` pushes `d.os` into the generator, with whole OBJECTs, and reads `a` above it.
    val optimized = Optimize.execute(relation
      .generate(Explode(docs), outputNames = Seq("d"))
      .select($"d".getField("os").getField("a"))
      .analyze)
    assert(optimized.resolved)
    val aliases = collectGeneratedAliases(optimized)
    val expected = relation
      .select($"docs".getField("os").as(aliases(0)))
      .generate(Explode($"${aliases(0)}"), unrequiredChildIndex = Seq(0), outputNames = Seq("d"))
      .select($"d".getField("a").as("d.os.a"))
      .analyze
    comparePlans(optimized, expected)
  }

  test("A FileType field read in a struct that a generator produces pushes the FILE") {
    val docs = AttributeReference("docs", ArrayType(StructType(Seq(
      StructField("name", StringType),
      StructField("f", FileType.external),
      StructField("n", IntegerType)))))()
    val relation = LocalRelation(AttributeReference("id", IntegerType)(), docs)

    // `d.f.uri` pushes `d.f` into the generator and reads `uri` above it.
    val query = relation
      .generate(Explode(docs), outputNames = Seq("d"))
      .select($"d".getField("f").getField("uri"))
      .analyze
    val optimized = Optimize.execute(query)
    assert(optimized.resolved)
    val aliases = collectGeneratedAliases(optimized)
    val expected = relation
      .select($"docs".getField("f").as(aliases(0)))
      .generate(Explode($"${aliases(0)}"), unrequiredChildIndex = Seq(0), outputNames = Seq("d"))
      .select($"d".getField("uri").as("d.f.uri"))
      .analyze
    comparePlans(optimized, expected)

    // Several fields of the FILE share the one pushed FILE.
    val twoQuery = relation
      .generate(Explode(docs), outputNames = Seq("d"))
      .select($"d".getField("f").getField("uri"), $"d".getField("f").getField("size"))
      .analyze
    val twoOptimized = Optimize.execute(twoQuery)
    val twoAliases = collectGeneratedAliases(twoOptimized)
    assert(twoAliases.size == 1)
    val twoExpected = relation
      .select($"docs".getField("f").as(twoAliases(0)))
      .generate(Explode($"${twoAliases(0)}"), unrequiredChildIndex = Seq(0),
        outputNames = Seq("d"))
      .select($"d".getField("uri").as("d.f.uri"), $"d".getField("size").as("d.f.size"))
      .analyze
    comparePlans(twoOptimized, twoExpected)

    // A read of the FILE together with another field of the element is not pushed, since the
    // generator can take only one field.
    val mixedQuery = relation
      .generate(Explode(docs), outputNames = Seq("d"))
      .select($"d".getField("f").getField("uri"), $"d".getField("n"))
      .analyze
    val mixedOptimized = Optimize.execute(mixedQuery)
    val mixedExpected = relation
      .select(docs)
      .generate(Explode(docs), unrequiredChildIndex = Seq(0), outputNames = Seq("d"))
      .select($"d".getField("f").getField("uri").as("d.f.uri"), $"d".getField("n").as("d.n"))
      .analyze
    comparePlans(mixedOptimized, mixedExpected)
  }

  // Every attribute that an operator reads must have the data type its child produces. A read
  // that keeps the type of an element before a field was pushed into the generator breaks this.
  private def assertReferencesMatchChildren(plan: LogicalPlan): Unit = {
    plan.foreach { op =>
      val childOutput = op.children.flatMap(_.output).map(a => a.exprId -> a.dataType).toMap
      op.expressions.flatMap(_.collect { case a: AttributeReference => a }).foreach { a =>
        childOutput.get(a.exprId).foreach { dt =>
          assert(dt == a.dataType, s"${a.name} reads ${a.dataType} but the child has $dt:\n$op")
        }
      }
    }
  }

  private def testCaseVariantReads(
      elementType: StructType,
      selects: Seq[(String, Seq[String])]): Unit = {
    val docs = AttributeReference("docs", ArrayType(elementType))()
    val relation = LocalRelation(AttributeReference("id", IntegerType)(), docs)
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      Seq(
        (Explode(docs), Seq("d")),
        (PosExplode(docs), Seq("pos", "d"))).foreach { case (generator, names) =>
        selects.foreach { case (label, paths) =>
          val projections = paths.map { path =>
            path.split('.').foldLeft($"d": Expression) { (e, n) =>
              UnresolvedExtractValue(e, Literal(n))
            }
          }
          // The position is read too, as ColumnPruning handles a Generate whose output is not
          // all read before the rule gets to it.
          val withPos = if (names.contains("pos")) $"pos" +: projections else projections
          val query = relation.generate(generator, outputNames = names)
            .select(withPos: _*).analyze
          val optimized = Optimize.execute(query)
          withClue(s"$label, ${generator.prettyName}: ") {
            assert(optimized.resolved)
            // Exactly one field is pushed into the generator.
            assert(optimized.flatMap(_.expressions.flatMap(_.collect {
              case a @ Alias(_: GetArrayStructFields, _) => a
            })).size == 1)
            assertReferencesMatchChildren(optimized)
          }
        }
      }
    }
  }

  test("Reads of an exploded struct that differ in letter case use the pushed field") {
    val fileElement = StructType(Seq(
      StructField("name", StringType),
      StructField("f", FileType.external),
      StructField("payload", BinaryType)))
    testCaseVariantReads(fileElement, Seq(
      "d.f with d.F.uri" -> Seq("f", "F.uri"),
      "d.F with d.f.uri" -> Seq("F", "f.uri")))
    val deeper = StructType(Seq(
      StructField("name", StringType),
      StructField("s", StructType(Seq(
        StructField("f", FileType.external), StructField("x", IntegerType)))),
      StructField("payload", BinaryType)))
    testCaseVariantReads(deeper, Seq(
      "d.s.f with d.S.f.uri" -> Seq("s.f", "S.f.uri"),
      "d.s with d.S.f.uri" -> Seq("s", "S.f.uri")))
    // The same holds for a plain struct, which the rule handled before FILE was involved.
    val plain = StructType(Seq(
      StructField("name", StringType),
      StructField("s", StructType(Seq(
        StructField("x", IntegerType), StructField("y", IntegerType)))),
      StructField("payload", BinaryType)))
    testCaseVariantReads(plain, Seq("d.s with d.S.x" -> Seq("s", "S.x")))
  }

  private def get(e: Expression, names: String*): Expression =
    names.foldLeft(e) { (c, n) => UnresolvedExtractValue(c, Literal(n)) }

  test("A lookup keyed by the pushed field of an exploded struct keeps the generator input") {
    val xy = StructType(Seq(StructField("x", IntegerType), StructField("y", IntegerType)))
    val fileElement = StructType(Seq(
      StructField("f", FileType.external),
      StructField("m", MapType(StringType, xy)),
      StructField("a", ArrayType(xy)),
      StructField("n", IntegerType)))
    val plainElement = StructType(Seq(
      StructField("k", IntegerType),
      StructField("m", MapType(IntegerType, xy)),
      StructField("n", IntegerType)))
    // (element type, label, projections over d)
    val cases = Seq[(StructType, String, Expression => Seq[Expression])](
      (fileElement, "map keyed by d.f.uri", d =>
        Seq(get(d, "f", "uri"),
          get(UnresolvedExtractValue(get(d, "m"), get(d, "f", "uri")), "x"))),
      (fileElement, "array indexed by d.f.size", d =>
        Seq(get(d, "f", "size"),
          get(UnresolvedExtractValue(get(d, "a"), get(d, "f", "size")), "x"))),
      (plainElement, "map keyed by d.k", d =>
        Seq(get(d, "k"), get(UnresolvedExtractValue(get(d, "m"), get(d, "k")), "x"))))
    withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
      cases.foreach { case (elementType, label, projections) =>
        val docs = AttributeReference("docs", ArrayType(elementType))()
        val relation = LocalRelation(AttributeReference("id", IntegerType)(), docs)
        Seq((Explode(docs), Seq("d")), (PosExplode(docs), Seq("pos", "d")))
          .foreach { case (generator, names) =>
            val reads = projections($"d")
            val withPos = if (names.contains("pos")) $"pos" +: reads else reads
            val query = relation.generate(generator, outputNames = names)
              .select(withPos: _*).analyze
            val optimized = Optimize.execute(query)
            withClue(s"$label, ${generator.prettyName}: ") {
              assert(optimized.resolved)
              // The generator input is not rewritten and no field is pushed into it.
              val generators = optimized.collect { case g: Generate => g }
              assert(generators.size == 1)
              assert(generators.head.generator.children.head.semanticEquals(docs))
              assertReferencesMatchChildren(optimized)
            }
          }
      }
    }
  }

  test("A FILE read through an array lookup of an exploded struct pushes the field that " +
    "holds the FILE") {
    val element = StructType(Seq(
      StructField("files", ArrayType(FileType.external)),
      StructField("payload", BinaryType)))
    val docs = AttributeReference("docs", ArrayType(element))()
    val idx = AttributeReference("idx", IntegerType)()
    val relation = LocalRelation(AttributeReference("id", IntegerType)(), docs, idx)
    val cases = Seq[(String, Expression => Seq[Expression], Boolean)](
      // The read keeps only the pushed field above the generator, which now holds the array
      // of FILEs, so a literal index becomes an index into that array.
      ("d.files[0].uri",
        d => Seq(get(UnresolvedExtractValue(get(d, "files"), Literal(0)), "uri")), false),
      ("element_at(d.files, 1).uri",
        d => Seq(get(ElementAt(get(d, "files"), Literal(1)), "uri")), false),
      ("element_at(d.files, p + 1).uri",
        d => Seq(get(ElementAt(get(d, "files"), $"pos" + 1), "uri")), true),
      // A literal index and an outside index in one query share the one pushed field.
      ("d.files[0].size with element_at(d.files, idx).uri", d =>
        Seq(get(UnresolvedExtractValue(get(d, "files"), Literal(0)), "size"),
          get(ElementAt(get(d, "files"), idx), "uri")), false))
    cases.foreach { case (label, reads, posOnly) =>
      val generatorAndNames = if (posOnly) Seq((PosExplode(docs), Seq("pos", "d")))
        else Seq((Explode(docs), Seq("d")), (PosExplode(docs), Seq("pos", "d")))
      generatorAndNames.foreach {
        case (generator, names) =>
          val readExprs = reads($"d")
          val projections = if (names.contains("pos")) $"pos" +: readExprs else readExprs
          val query = relation.generate(generator, outputNames = names)
            .select(projections: _*).analyze
          val optimized = Optimize.execute(query)
          withClue(s"$label, ${generator.prettyName}: ") {
            assert(optimized.resolved)
            // The field that holds the FILE is pushed into the generator.
            val generators = optimized.collect { case g: Generate => g }
            assert(generators.size == 1)
            val aliases = optimized.flatMap(_.expressions.flatMap(_.collect {
              case a @ Alias(g: GetArrayStructFields, _) if g.field.name == "files" => a
            }))
            assert(aliases.size == 1, optimized)
            assert(generators.head.generator.children.head.semanticEquals(aliases.head.toAttribute))
            assertReferencesMatchChildren(optimized)
            // Every extractor reads a child of the type it accepts, on every operator: the
            // pushed extractor sits in the Project below the Generate.
            optimized.foreach { op =>
              op.expressions.foreach(_.foreach {
                case e: GetArrayItem => assert(e.child.dataType.isInstanceOf[ArrayType])
                case e: ElementAt => assert(e.left.dataType.isInstanceOf[ArrayType])
                case e: GetStructField => assert(e.child.dataType.isInstanceOf[StructType] ||
                  e.child.dataType.isInstanceOf[FileType])
                case _ =>
              })
            }
          }
      }
    }
  }

  test("A FILE read with an outside reference pushes a field into the generator") {
    val element = StructType(Seq(
      StructField("files", ArrayType(FileType.external)),
      StructField("f", FileType.external),
      StructField("payload", BinaryType)))
    val docs = AttributeReference("docs", ArrayType(element))()
    val idx = AttributeReference("idx", IntegerType)()
    val fallback = AttributeReference("fallback", FileType.external)()
    val condition = AttributeReference("condition", BooleanType)()
    val relation = LocalRelation(docs, idx, fallback, condition)
    val cases = Seq[(String, Expression => Expression, String)](
      ("element_at(d.files, idx).uri", d => get(ElementAt(get(d, "files"), idx), "uri"),
        "files"),
      ("coalesce(d.f, fallback).uri", d => get(Coalesce(Seq(get(d, "f"), fallback)), "uri"),
        "f"),
      ("if(condition, d.f, fallback).uri", d => get(If(condition, get(d, "f"), fallback), "uri"),
        "f"))
    withSQLConf(
        SQLConf.FILE_TYPE_ENABLED.key -> "true",
        SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> "true",
        SQLConf.NESTED_PRUNING_ON_EXPRESSIONS.key -> "true") {
      cases.foreach { case (label, read, field) =>
        Seq((Explode(docs), Seq("d")), (PosExplode(docs), Seq("pos", "d"))).foreach {
          case (generator, names) =>
            val projections = if (names.contains("pos")) Seq($"pos", read($"d"))
              else Seq(read($"d"))
            val query = relation.generate(generator, outputNames = names)
              .select(projections: _*).analyze
            val optimized = Optimize.execute(query)
            withClue(s"$label, ${generator.prettyName}: $optimized") {
              assert(optimized.resolved)
              val generators = optimized.collect { case g: Generate => g }
              assert(generators.size == 1)
              val aliases = optimized.flatMap(_.expressions.flatMap(_.collect {
                case a @ Alias(g: GetArrayStructFields, _) if g.field.name == field => a
              }))
              assert(aliases.size == 1)
              assert(generators.head.generator.children.head
                .semanticEquals(aliases.head.toAttribute))
              assertReferencesMatchChildren(optimized)
              // Every extractor reads a child of the type it accepts, on every operator: the
              // pushed extractor sits in the Project below the Generate.
              optimized.foreach { op =>
                op.expressions.foreach(_.foreach {
                  case e: GetArrayItem => assert(e.child.dataType.isInstanceOf[ArrayType])
                  case e: ElementAt => assert(e.left.dataType.isInstanceOf[ArrayType])
                  case e: GetStructField => assert(e.child.dataType.isInstanceOf[StructType] ||
                    e.child.dataType.isInstanceOf[FileType])
                  case _ =>
                })
              }
            }
        }
      }
    }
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
