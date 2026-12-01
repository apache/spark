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

package org.apache.spark.sql.pipelines.util

import scala.util.Success

import org.apache.spark.{SparkException, SparkUnsupportedOperationException}
import org.apache.spark.sql.{AnalysisException, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.util.{GeneratedColumn, IdentityColumn}
import org.apache.spark.sql.connector.catalog.{
  CatalogV2Util,
  Identifier,
  InMemoryTableCatalog,
  TableChange,
  TableInfo
}
import org.apache.spark.sql.pipelines.graph.{
  FlowFunction,
  FlowFunctionResult,
  Input,
  QueryContext,
  QueryOrigin,
  ResolvedFlow,
  StreamingFlow,
  UntypedFlow
}
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class SchemaInferenceUtilsSuite extends QueryTest with SharedSparkSession {
  import TableChangeExtractors._

  /** A [[FlowFunction]] that throws if invoked; the inferSchemaFromFlows test builds resolved
   * flows directly. */
  private val noOpFlowFunction: FlowFunction = new FlowFunction {
    override def call(
        allInputs: Set[TableIdentifier],
        availableInputs: Seq[Input],
        configuration: Map[String, String],
        queryContext: QueryContext,
        queryOrigin: QueryOrigin): FlowFunctionResult =
      throw new UnsupportedOperationException(
        "noOpFlowFunction.call should not be invoked from SchemaInferenceUtilsSuite tests")
  }

  private val queryContext = QueryContext(currentCatalog = Some("c"), currentDatabase = Some("d"))

  /** A resolved flow with the given identifier and output schema, writing to `destination`. */
  private def resolvedFlow(
      identifier: TableIdentifier,
      destination: TableIdentifier,
      schema: StructType): ResolvedFlow = {
    val df = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], schema)
    val flow = UntypedFlow(
      identifier = identifier,
      destinationIdentifier = destination,
      func = noOpFlowFunction,
      queryContext = queryContext,
      sqlConf = Map.empty,
      once = false,
      origin = QueryOrigin.empty)
    new StreamingFlow(
      flow,
      FlowFunctionResult(
        requestedInputs = Set.empty,
        batchInputs = Set.empty,
        streamingInputs = Set.empty,
        usedExternalInputs = Set.empty,
        dataFrame = Success(df),
        sqlConf = Map.empty))
  }

  test("determineColumnChanges - adding new columns") {
    val currentSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("name", StringType)

    val targetSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("name", StringType)
      .add("age", IntegerType)
      .add("email", StringType, nullable = true, "Email address")

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)

    // Should have 2 changes - adding 'age' and 'email' columns
    assert(changes.length === 2)

    // Verify the changes are of the correct type and have the right properties
    val ageChange = changes
      .find {
        case addCol: TableChange.AddColumn => addCol.fieldNames().sameElements(Array("age"))
        case _ => false
      }
      .get
      .asInstanceOf[TableChange.AddColumn]

    val emailChange = changes
      .find {
        case addCol: TableChange.AddColumn => addCol.fieldNames().sameElements(Array("email"))
        case _ => false
      }
      .get
      .asInstanceOf[TableChange.AddColumn]

    // Verify age column properties
    assert(ageChange.dataType() === IntegerType)
    assert(ageChange.isNullable() === true) // Default nullable is true
    assert(ageChange.comment() === null)

    // Verify email column properties
    assert(emailChange.dataType() === StringType)
    assert(emailChange.isNullable() === true)
    assert(emailChange.comment() === "Email address")
  }

  test("determineColumnChanges - updating column types") {
    val currentSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("amount", DoubleType)
      .add("timestamp", TimestampType)

    val targetSchema = new StructType()
      .add("id", LongType, nullable = false) // Changed type from Int to Long
      .add("amount", DecimalType(10, 2)) // Changed type from Double to Decimal
      .add("timestamp", TimestampType) // No change

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)

    // Should have 2 changes - updating 'id' and 'amount' column types
    assert(changes.length === 2)

    // Verify the changes are of the correct type
    val idChange = changes
      .find {
        case update: TableChange.UpdateColumnType => update.fieldNames().sameElements(Array("id"))
        case _ => false
      }
      .get
      .asInstanceOf[TableChange.UpdateColumnType]

    val amountChange = changes
      .find {
        case update: TableChange.UpdateColumnType =>
          update.fieldNames().sameElements(Array("amount"))
        case _ => false
      }
      .get
      .asInstanceOf[TableChange.UpdateColumnType]

    // Verify the new data types
    assert(idChange.newDataType() === LongType)
    assert(amountChange.newDataType() === DecimalType(10, 2))
  }

  test("determineColumnChanges - updating nullability and comments") {
    val currentSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("name", StringType, nullable = true)
      .add("description", StringType, nullable = true, "Item description")

    val targetSchema = new StructType()
      .add("id", IntegerType, nullable = true) // Changed nullability
      .add("name", StringType, nullable = false) // Changed nullability
      .add("description", StringType, nullable = true, "Product description") // Changed comment

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)

    // Should have 3 changes - updating nullability for 'id' and 'name', and comment for
    // 'description'
    assert(changes.length === 3)

    // Verify the nullability changes
    val idNullabilityChange = changes
      .find {
        case update: TableChange.UpdateColumnNullability =>
          update.fieldNames().sameElements(Array("id"))
        case _ => false
      }
      .get
      .asInstanceOf[TableChange.UpdateColumnNullability]

    val nameNullabilityChange = changes
      .find {
        case update: TableChange.UpdateColumnNullability =>
          update.fieldNames().sameElements(Array("name"))
        case _ => false
      }
      .get
      .asInstanceOf[TableChange.UpdateColumnNullability]

    // Verify the comment change
    val descriptionCommentChange = changes
      .find {
        case update: TableChange.UpdateColumnComment =>
          update.fieldNames().sameElements(Array("description"))
        case _ => false
      }
      .get
      .asInstanceOf[TableChange.UpdateColumnComment]

    // Verify the new nullability values
    assert(idNullabilityChange.nullable() === true)
    assert(nameNullabilityChange.nullable() === false)

    // Verify the new comment
    assert(descriptionCommentChange.newComment() === "Product description")
  }

  test("determineColumnChanges - complex changes") {
    val currentSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("name", StringType)
      .add("old_field", BooleanType)

    val targetSchema = new StructType()
      .add("id", LongType, nullable = true) // Changed type and nullability
      // Added comment and changed nullability
      .add("name", StringType, nullable = false, "Full name")
      .add("new_field", StringType) // New field

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)

    // Should have these changes:
    // 1. Update id type
    // 2. Update id nullability
    // 3. Update name nullability
    // 4. Update name comment
    // 5. Add new_field
    // 6. Remove old_field
    assert(changes.length === 6)

    // Count the types of changes
    val typeChanges = changes.collect { case _: TableChange.UpdateColumnType => 1 }.size
    val nullabilityChanges = changes.collect {
      case _: TableChange.UpdateColumnNullability => 1
    }.size
    val commentChanges = changes.collect { case _: TableChange.UpdateColumnComment => 1 }.size
    val addColumnChanges = changes.collect { case _: TableChange.AddColumn => 1 }.size

    assert(typeChanges === 1)
    assert(nullabilityChanges === 2)
    assert(commentChanges === 1)
    assert(addColumnChanges === 1)
  }

  test("determineColumnChanges - no changes") {
    val schema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("name", StringType)
      .add("timestamp", TimestampType)

    // Same schema, no changes expected
    val changes = SchemaInferenceUtils.diffSchemas(schema, schema)
    assert(changes.isEmpty)
  }

  test("determineColumnChanges - deleting columns") {
    val currentSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("name", StringType)
      .add("age", IntegerType)
      .add("email", StringType)
      .add("phone", StringType)

    val targetSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("name", StringType)
      // age, email, and phone columns are removed

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)

    // Should have 3 changes - deleting 'age', 'email', and 'phone' columns
    assert(changes.length === 3)

    // Verify all changes are DeleteColumn operations
    val deleteChanges = changes.collect { case dc: TableChange.DeleteColumn => dc }
    assert(deleteChanges.length === 3)

    // Verify the specific columns being deleted
    val columnNames = deleteChanges.map(_.fieldNames()(0)).toSet
    assert(columnNames === Set("age", "email", "phone"))
  }

  test("determineColumnChanges - mixed additions and deletions") {
    val currentSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("first_name", StringType)
      .add("last_name", StringType)
      .add("age", IntegerType)

    val targetSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add("full_name", StringType) // New column
      .add("email", StringType) // New column
      .add("age", IntegerType) // Unchanged
      // first_name and last_name are removed

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)

    // Should have 4 changes:
    // - 2 additions (full_name, email)
    // - 2 deletions (first_name, last_name)
    assert(changes.length === 4)

    // Count the types of changes
    val addChanges = changes.collect { case ac: TableChange.AddColumn => ac }
    val deleteChanges = changes.collect { case dc: TableChange.DeleteColumn => dc }

    assert(addChanges.length === 2)
    assert(deleteChanges.length === 2)

    // Verify the specific columns being added and deleted
    val addedColumnNames = addChanges.map(_.fieldNames()(0)).toSet
    val deletedColumnNames = deleteChanges.map(_.fieldNames()(0)).toSet

    assert(addedColumnNames === Set("full_name", "email"))
    assert(deletedColumnNames === Set("first_name", "last_name"))
  }

  test("determineColumnChanges - a case-only difference is a drop-then-add, not a match") {
    // diffSchemas keys column identity on the EXACT field name, with no case normalization. So a
    // target `Value` against a persisted `value` is a distinct column: `value` is dropped and
    // `Value` added. This is what makes a case-only rename visible on the non-merging paths
    // (materialized views, full refresh), where targetSchema is the declared schema as-is.
    val currentSchema = new StructType().add("id", IntegerType).add("value", StringType)
    val targetSchema = new StructType().add("id", IntegerType).add("Value", StringType)

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)

    val addChanges = changes.collect { case ac: TableChange.AddColumn => ac.fieldNames()(0) }
    val deleteChanges = changes.collect { case dc: TableChange.DeleteColumn => dc.fieldNames()(0) }
    assert(addChanges === Seq("Value"))
    assert(deleteChanges === Seq("value"))
  }

  test("determineColumnChanges - two declared columns differing only in case are both kept") {
    // A declared schema carrying both `value` and `Value` reaches diffSchemas verbatim (nothing on
    // the create path rejects duplicate-cased columns). Exact-name keying must surface BOTH as
    // additions; normalizing the lookup key would collapse them and silently keep an arbitrary one
    // (whichever came last), losing a column the user declared.
    val currentSchema = new StructType().add("id", IntegerType)
    val targetSchema = new StructType()
      .add("id", IntegerType)
      .add("value", StringType)
      .add("Value", IntegerType)

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)

    val added = changes.collect { case ac: TableChange.AddColumn =>
      ac.fieldNames()(0) -> ac.dataType()
    }.toMap
    assert(added === Map("value" -> StringType, "Value" -> IntegerType))
  }

  test("mergeSchemas - a nested field differing only in case folds onto the existing field when " +
    "case-insensitive") {
    // The nested analog of the top-level case-only fold. `StructType.merge` propagates the
    // case-sensitivity flag into nested struct merges (SPARK-58525), so the incoming `s.Value` is
    // matched to the existing `s.value` and the struct keeps a single field with the persisted
    // (left) spelling -- rather than growing a second, case-differing nested field.
    val currentSchema = new StructType()
      .add("id", IntegerType)
      .add("s", new StructType().add("value", StringType))
    val dataSchema = new StructType()
      .add("id", IntegerType)
      .add("s", new StructType().add("Value", StringType))

    val merged =
      SchemaMergingUtils.mergeSchemas(currentSchema, dataSchema, caseSensitive = false)
    assert(merged === currentSchema)

    // Because the merge is a no-op, evolution derives no table changes at all: in particular the
    // nested struct is NOT rewritten (which would be an UpdateColumnType on `s`).
    assert(
      SchemaInferenceUtils.diffSchemas(currentSchema, merged).isEmpty)
  }

  test("mergeSchemas - a nested field differing only in case stays distinct when case-sensitive") {
    // The case-sensitive control: `s.value` and `s.Value` are different fields, so the merged
    // struct carries both.
    val currentSchema = new StructType().add("s", new StructType().add("value", StringType))
    val dataSchema = new StructType().add("s", new StructType().add("Value", StringType))

    val merged = SchemaMergingUtils.mergeSchemas(currentSchema, dataSchema, caseSensitive = true)
    val expectedStruct = new StructType().add("value", StringType).add("Value", StringType)
    assert(merged === new StructType().add("s", expectedStruct))

    // Unlike the case-insensitive test above (where the merge is a no-op and no changes are
    // derived), evolution here must grow the `s` struct. The growth surfaces as an add of the
    // nested leaf `s.Value`, which is the portable shape; retyping `s` with the whole new struct
    // would be rejected by `CheckAnalysis`, which fails ALTER COLUMN ... TYPE on a struct.
    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, merged)
    assert(changes.length === 1)
    val addChange = changes.collect { case ac: TableChange.AddColumn => ac }
    assert(addChange.length === 1)
    assert(addChange.head.fieldNames() === Array("s", "Value"))
    assert(addChange.head.dataType() === StringType)
  }

  test("mergeSchemas - a nested case-only field whose type also changes fails to merge, and " +
    "diffSchemas reports it as a drop-then-add") {
    // A nested field that differs only in case AND changes type is rejected rather than silently
    // resolved. Note this is a *type* incompatibility, not a case one: `StructType.merge` never
    // widens numeric types, so `int` -> `long` fails identically for a same-cased field and at the
    // top level. The value of pinning it here is that case-insensitive matching does not turn an
    // incompatible type change into a silent merge -- the run still fails loudly, and the user's
    // remedy is a full refresh.
    val currentSchema = new StructType().add("s", new StructType().add("value", IntegerType))
    val dataSchema = new StructType().add("s", new StructType().add("Value", LongType))

    val ex = intercept[SparkException] {
      SchemaMergingUtils.mergeSchemas(currentSchema, dataSchema, caseSensitive = false)
    }
    assert(ex.getCondition === "CANNOT_MERGE_INCOMPATIBLE_DATA_TYPE")

    // Same-cased and top-level widening fail the same way, confirming the rejection is about the
    // type change rather than the case difference.
    intercept[SparkException] {
      SchemaMergingUtils.mergeSchemas(
        currentSchema,
        new StructType().add("s", new StructType().add("value", LongType)),
        caseSensitive = false)
    }
    intercept[SparkException] {
      SchemaMergingUtils.mergeSchemas(
        new StructType().add("v", IntegerType),
        new StructType().add("v", LongType),
        caseSensitive = false)
    }

    // Diffing the two schemas directly (rather than diffing against their merge, which fails
    // above) reports a drop-then-add of the nested leaf, since `diffSchemas` keys column identity
    // on the exact name at every level. This is the nested analog of the top-level rule pinned by
    // "a case-only difference is a drop-then-add, not a match", and it is only reachable on the
    // non-merging paths, where the declared schema is used as-is.
    {
      val changes = SchemaInferenceUtils.diffSchemas(currentSchema, dataSchema)
      assert(changes.length === 2, s"changes=$changes")
      val added = changes.collect { case ac: TableChange.AddColumn => ac }
      assert(added.length === 1, s"changes=$changes")
      assert(added.head.fieldNames() === Array("s", "Value"))
      assert(added.head.dataType() === LongType)
      val deleted = changes.collect { case dc: TableChange.DeleteColumn => dc }
      assert(deleted.length === 1, s"changes=$changes")
      assert(deleted.head.fieldNames() === Array("s", "value"))
      assert(!changes.exists(_.isInstanceOf[TableChange.UpdateColumnType]))
    }
  }

  test("diffSchemas - a leaf added to a struct is a nested add, not a retype of the parent") {
    val currentSchema = new StructType()
      .add("id", IntegerType)
      .add("point", new StructType().add("x", DoubleType).add("y", DoubleType))
    val targetSchema = new StructType()
      .add("id", IntegerType)
      .add(
        "point",
        new StructType()
          .add("x", DoubleType)
          .add("y", DoubleType)
          .add("z", DoubleType))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(addsOf(changes) === Map(Seq("point", "z") -> ((DoubleType, true, null))))
  }

  test("diffSchemas - a leaf added to a deeply nested struct carries the full path") {
    val inner = new StructType().add("c", IntegerType)
    val currentSchema = new StructType().add("a", new StructType().add("b", inner))
    val targetSchema = new StructType()
      .add("a", new StructType().add("b", inner.add("d", StringType)))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(addsOf(changes).keySet === Set(Seq("a", "b", "d")))
  }

  test("diffSchemas - an added nested leaf keeps its declared nullability and comment") {
    val currentSchema = new StructType()
      .add("s", new StructType().add("a", IntegerType))
    val targetSchema = new StructType().add(
      "s",
      new StructType()
        .add("a", IntegerType)
        .add("b", StringType, nullable = false, "a comment"))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(addsOf(changes) === Map(Seq("s", "b") -> ((StringType, false, "a comment"))))
  }

  test("diffSchemas - a leaf removed from a struct is a nested delete") {
    val currentSchema = new StructType()
      .add("s", new StructType().add("a", IntegerType).add("b", StringType))
    val targetSchema = new StructType()
      .add("s", new StructType().add("a", IntegerType))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(deletesOf(changes) === Set(Seq("s", "b")))
  }

  test("diffSchemas - a leaf type change inside a struct is a nested type update") {
    val currentSchema = new StructType()
      .add("s", new StructType().add("a", IntegerType))
    val targetSchema = new StructType()
      .add("s", new StructType().add("a", LongType))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(typeUpdatesOf(changes) === Map(Seq("s", "a") -> LongType))
  }

  test("diffSchemas - nested leaf nullability and comment changes are emitted at the leaf") {
    val currentSchema = new StructType()
      .add("s", new StructType().add("a", IntegerType, nullable = true, "old"))
    val targetSchema = new StructType()
      .add("s", new StructType().add("a", IntegerType, nullable = false, "new"))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 2, s"changes=$changes")
    assert(nullabilityUpdatesOf(changes) === Map(Seq("s", "a") -> false))
    assert(commentUpdatesOf(changes) === Map(Seq("s", "a") -> "new"))
  }

  test("diffSchemas - a field added to a struct inside an array uses the element path") {
    val currentSchema = new StructType()
      .add("points", ArrayType(new StructType().add("x", DoubleType)))
    val targetSchema = new StructType()
      .add("points", ArrayType(new StructType().add("x", DoubleType).add("y", DoubleType)))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(addsOf(changes).keySet === Set(Seq("points", "element", "y")))
  }

  test("diffSchemas - a field added to a struct inside a map value uses the value path") {
    val currentSchema = new StructType().add(
      "points",
      MapType(StringType, new StructType().add("x", DoubleType)))
    val targetSchema = new StructType()
      .add(
        "points",
        MapType(StringType, new StructType().add("x", DoubleType).add("y", DoubleType)))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(addsOf(changes).keySet === Set(Seq("points", "value", "y")))
  }

  test("diffSchemas - a field added to a struct inside a map key uses the key path") {
    val currentSchema = new StructType().add(
      "points",
      MapType(new StructType().add("x", DoubleType), LongType))
    val targetSchema = new StructType()
      .add(
        "points",
        MapType(new StructType().add("x", DoubleType).add("y", DoubleType), LongType))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(addsOf(changes).keySet === Set(Seq("points", "key", "y")))
  }

  test("diffSchemas - an element type change inside an array uses the element path") {
    val currentSchema = new StructType().add("vals", ArrayType(IntegerType))
    val targetSchema = new StructType().add("vals", ArrayType(LongType))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(typeUpdatesOf(changes) === Map(Seq("vals", "element") -> LongType))
  }

  test("diffSchemas - a map value type change uses the value path") {
    val currentSchema = new StructType()
      .add("m", MapType(StringType, IntegerType))
    val targetSchema = new StructType()
      .add("m", MapType(StringType, LongType))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(typeUpdatesOf(changes) === Map(Seq("m", "value") -> LongType))
  }

  test("diffSchemas - an array containsNull change is a nullability update on the element") {
    val currentSchema = new StructType()
      .add("vals", ArrayType(IntegerType, containsNull = false))
    val targetSchema = new StructType()
      .add("vals", ArrayType(IntegerType, containsNull = true))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(nullabilityUpdatesOf(changes) === Map(Seq("vals", "element") -> true))
  }

  test("diffSchemas - a map valueContainsNull change is a nullability update on the value") {
    val currentSchema = new StructType().add(
      "m", MapType(StringType, IntegerType, valueContainsNull = false))
    val targetSchema = new StructType().add(
      "m", MapType(StringType, IntegerType, valueContainsNull = true))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(nullabilityUpdatesOf(changes) === Map(Seq("m", "value") -> true))
  }

  test("diffSchemas - a wholly new struct column stays a single top-level add") {
    val newStruct = new StructType().add("x", DoubleType).add("y", DoubleType)
    val currentSchema = new StructType().add("id", IntegerType)
    val targetSchema = new StructType()
      .add("id", IntegerType)
      .add("point", newStruct)

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(addsOf(changes) === Map(Seq("point") -> ((newStruct, true, null))))
  }

  test("diffSchemas - a whole struct column removed stays a single top-level delete") {
    val currentSchema = new StructType()
      .add("id", IntegerType)
      .add("point", new StructType().add("x", DoubleType))
    val targetSchema = new StructType().add("id", IntegerType)

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(deletesOf(changes) === Set(Seq("point")))
  }

  test("diffSchemas - a struct replaced by an atomic type is a type update on the column") {
    val currentSchema = new StructType()
      .add("s", new StructType().add("a", IntegerType))
    val targetSchema = new StructType().add("s", StringType)

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(typeUpdatesOf(changes) === Map(Seq("s") -> StringType))
  }

  test("diffSchemas - identical nested schemas produce no changes") {
    val schema = new StructType()
      .add("s", new StructType().add("a", IntegerType).add("b", StringType))
      .add("arr", ArrayType(new StructType().add("x", DoubleType)))
      .add("m", MapType(StringType, new StructType().add("y", DoubleType)))

    assert(SchemaInferenceUtils.diffSchemas(schema, schema).isEmpty)
  }

  test("diffSchemas - independent nested changes are all emitted at their own leaves") {
    val currentSchema = new StructType()
      .add(
        "s",
        new StructType()
          .add("a", IntegerType)
          .add("gone", StringType))
      .add("arr", ArrayType(new StructType().add("x", DoubleType)))
      .add("top", IntegerType)
    val targetSchema = new StructType()
      .add(
        "s",
        new StructType()
          .add("a", IntegerType)
          .add("added", StringType))
      .add("arr", ArrayType(new StructType().add("x", DoubleType).add("z", DoubleType)))
      .add("top", IntegerType)
      .add("brand_new", BooleanType)

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(
      addsOf(changes).keySet === Set(
        Seq("s", "added"),
        Seq("arr", "element", "z"),
        Seq("brand_new")),
      s"changes=$changes")
    assert(
      deletesOf(changes) === Set(Seq("s", "gone")),
      s"changes=$changes")
    assert(typeUpdatesOf(changes).isEmpty, s"changes=$changes")
  }

  test("diffSchemas - DSv2 catalog respects emitted nested changes") {
    val currentNestedStruct =
      new StructType().add("x", DoubleType, nullable = false, "old comment")
    val currentSchema = new StructType()
      .add("struct", currentNestedStruct)
      .add("array", ArrayType(currentNestedStruct))
      .add("map", MapType(currentNestedStruct, currentNestedStruct))

    val targetNestedStruct =
      new StructType()
        .add("x", DoubleType, nullable = true, "new comment")
        .add("y", DoubleType)
    // Add `y`, make `x` nullable, and update its comment in every nested struct.
    val targetSchema = new StructType()
      .add("struct", targetNestedStruct)
      .add("array", ArrayType(targetNestedStruct))
      .add("map", MapType(targetNestedStruct, targetNestedStruct))

    val catalog = new InMemoryTableCatalog
    catalog.initialize("test", CaseInsensitiveStringMap.empty())
    val ident = Identifier.of(Array.empty, "t")
    catalog.createTable(ident, new TableInfo.Builder().withSchema(currentSchema).build())

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    val updated = catalog.alterTable(ident, changes: _*)

    assert(
      CatalogV2Util.clearIds(updated.columns()) ===
        CatalogV2Util.structTypeToV2Columns(targetSchema, keepIds = false))
  }

  test("SPARK-59268: diffSchemas - comment-only changes under a single array or map level are " +
    "emitted at the leaf") {
    def schema(comment: String): StructType = {
      val arrElement = new StructType().add("a", IntegerType, nullable = true, comment)
      val mapStruct = new StructType().add("x", IntegerType, nullable = true, comment)
      new StructType()
        .add("arr", ArrayType(arrElement))
        .add("m", MapType(mapStruct, mapStruct))
    }

    // The array element and the map key and value are structs, not arrays or maps, so the comment
    // changes on their fields are emitted rather than rejected.
    val changes = SchemaInferenceUtils.diffSchemas(schema("old"), schema("new"))
    assert(changes.length === 3, s"changes=$changes")
    assert(commentUpdatesOf(changes) === Map(
      Seq("arr", "element", "a") -> "new",
      Seq("m", "key", "x") -> "new",
      Seq("m", "value", "x") -> "new"))
  }

  test("diffSchemas - array<array<struct>> throws unsupported error") {
    val innerCurrent =
      ArrayType(new StructType().add("x", IntegerType).add("y", StringType))
    val innerTarget = ArrayType(new StructType().add("x", IntegerType))

    val currentSchema = new StructType().add("a", ArrayType(innerCurrent))
    val targetSchema = new StructType().add("a", ArrayType(innerTarget))

    // CatalogV2Util cannot resolve paths with consecutive element/key/value
    // segments (SPARK-59188), so diffSchemas rejects nested complex type
    // evolution rather than emitting changes the catalog cannot apply.
    checkError(
      intercept[SparkUnsupportedOperationException](
        SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)),
      condition =
        "PIPELINE_NESTED_COMPLEX_TYPE_SCHEMA_EVOLUTION_UNSUPPORTED",
      parameters = Map(
        "columnPath" -> "a.element",
        "currentType" -> innerCurrent.simpleString,
        "targetType" -> innerTarget.simpleString))
  }

  test("diffSchemas - map<string, array<struct>> throws unsupported error") {
    val valCurrent = ArrayType(new StructType().add("x", IntegerType))
    val valTarget = ArrayType(
      new StructType().add("x", IntegerType).add("y", StringType))

    val currentSchema = new StructType()
      .add("m", MapType(StringType, valCurrent))
    val targetSchema = new StructType()
      .add("m", MapType(StringType, valTarget))

    checkError(
      intercept[SparkUnsupportedOperationException](
        SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)),
      condition =
        "PIPELINE_NESTED_COMPLEX_TYPE_SCHEMA_EVOLUTION_UNSUPPORTED",
      parameters = Map(
        "columnPath" -> "m.value",
        "currentType" -> valCurrent.simpleString,
        "targetType" -> valTarget.simpleString))
  }

  test("SPARK-59268: diffSchemas - comment change under array<array<struct>> throws a " +
    "comment-specific error") {
    def schema(comment: String): StructType = new StructType()
      .add("arr", ArrayType(ArrayType(
        new StructType().add("a", IntegerType, nullable = true, comment))))

    // The only rejected change is the comment on `arr.element.element.a`, so the error names that
    // field rather than reporting two identical element types.
    checkError(
      intercept[SparkUnsupportedOperationException](
        SchemaInferenceUtils.diffSchemas(schema("c1"), schema("c2"))),
      condition = "PIPELINE_NESTED_COMPLEX_TYPE_COMMENT_CHANGE_UNSUPPORTED",
      parameters = Map("columnPath" -> "arr.element.element.a"))
  }

  test("SPARK-59268: diffSchemas - several comment changes under array<array<struct>> are all " +
    "named in the comment-specific error") {
    def schema(aComment: String, bComment: String): StructType = new StructType()
      .add("arr", ArrayType(ArrayType(new StructType()
        .add("a", IntegerType, nullable = true, aComment)
        .add("b", IntegerType, nullable = true, bComment))))

    // Both rejected changes are comment changes, so the error lists both fields; a user who
    // declares one of the comments would otherwise fail again on the other.
    checkError(
      intercept[SparkUnsupportedOperationException](
        SchemaInferenceUtils.diffSchemas(schema("x", "y"), schema("x2", "y2"))),
      condition = "PIPELINE_NESTED_COMPLEX_TYPE_COMMENT_CHANGE_UNSUPPORTED",
      parameters = Map("columnPath" -> "arr.element.element.a, arr.element.element.b"))
  }

  test("SPARK-59268: diffSchemas - comment change under map<string, array<struct>> throws a " +
    "comment-specific error") {
    def schema(comment: String): StructType = new StructType()
      .add("m", MapType(StringType, ArrayType(
        new StructType().add("x", IntegerType, nullable = true, comment))))

    checkError(
      intercept[SparkUnsupportedOperationException](
        SchemaInferenceUtils.diffSchemas(schema("c1"), schema(null))),
      condition = "PIPELINE_NESTED_COMPLEX_TYPE_COMMENT_CHANGE_UNSUPPORTED",
      parameters = Map("columnPath" -> "m.value.element.x"))
  }

  test("SPARK-59268: diffSchemas - comment change mixed with a type change under " +
    "array<array<struct>> throws the type-change error") {
    val innerCurrent =
      ArrayType(new StructType().add("a", IntegerType, nullable = true, "c1"))
    val innerTarget = ArrayType(
      new StructType().add("a", IntegerType, nullable = true, "c2").add("b", StringType))

    val currentSchema = new StructType().add("arr", ArrayType(innerCurrent))
    val targetSchema = new StructType().add("arr", ArrayType(innerTarget))

    // Not every rejected change is a comment change, so the general error is kept.
    checkError(
      intercept[SparkUnsupportedOperationException](
        SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)),
      condition = "PIPELINE_NESTED_COMPLEX_TYPE_SCHEMA_EVOLUTION_UNSUPPORTED",
      parameters = Map(
        "columnPath" -> "arr.element",
        "currentType" -> innerCurrent.simpleString,
        "targetType" -> innerTarget.simpleString))
  }

  test("diffSchemas - map<struct, map<string, int>> recurses into struct key") {
    val keyCurrent = new StructType().add("a", IntegerType)
    val keyTarget =
      new StructType().add("a", IntegerType).add("b", StringType)

    val currentSchema = new StructType()
      .add("m", MapType(keyCurrent, MapType(StringType, IntegerType)))
    val targetSchema = new StructType()
      .add("m", MapType(keyTarget, MapType(StringType, IntegerType)))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    // The key is a struct, so leaf-level diff is emitted.
    assert(changes.length === 1, s"changes=$changes")
    assert(
      addsOf(changes) ===
        Map(Seq("m", "key", "b") -> ((StringType, true, null))))
  }

  test("diffSchemas - identical nested array<array<struct>> produces no changes") {
    val inner = ArrayType(new StructType().add("x", IntegerType))
    val schema = new StructType().add("a", ArrayType(inner))
    assert(SchemaInferenceUtils.diffSchemas(schema, schema).isEmpty)
  }

  test("diffSchemas - non-type changes on nested elements are supported") {
    // Due to SPARK-59188, type changes on nested array/map elements are unsupported. But other
    // schema changes like nullability are still supported.
    val currentSchema = new StructType()
      .add("a", ArrayType(ArrayType(IntegerType), containsNull = false))
    val targetSchema = new StructType()
      .add("a", ArrayType(ArrayType(IntegerType), containsNull = true))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(nullabilityUpdatesOf(changes) === Map(Seq("a", "element") -> true))
  }

  /** Current default SQL of each [[TableChange.UpdateColumnDefaultValue]], keyed by path. */
  private def defaultUpdatesOf(changes: Seq[TableChange]): Map[Seq[String], Option[String]] =
    changes.collect { case u: TableChange.UpdateColumnDefaultValue =>
      u.fieldNames().toSeq -> Option(u.newCurrentDefault()).map(_.getSql)
    }.toMap

  private def intWithDefault(name: String, currentDefault: String): StructField =
    StructField(name, IntegerType).withCurrentDefaultValue(currentDefault)

  test("SPARK-59269: diffSchemas - a changed current default is a default value update") {
    val currentSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add(intWithDefault("score", "0"))
    val targetSchema = new StructType()
      .add("id", IntegerType, nullable = false)
      .add(intWithDefault("score", "42"))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(defaultUpdatesOf(changes) === Map(Seq("score") -> Some("42")))
  }

  test("SPARK-59269: diffSchemas - setting and dropping a current default") {
    val currentSchema = new StructType()
      .add("a", IntegerType)
      .add(intWithDefault("b", "1"))
    val targetSchema = new StructType()
      .add(intWithDefault("a", "7"))
      .add("b", IntegerType)

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 2, s"changes=$changes")
    assert(defaultUpdatesOf(changes) === Map(Seq("a") -> Some("7"), Seq("b") -> None))
  }

  test("SPARK-59269: diffSchemas - a nested field's default change uses the nested path") {
    val currentSchema = new StructType()
      .add("s", new StructType().add(intWithDefault("x", "1")))
    val targetSchema = new StructType()
      .add("s", new StructType().add(intWithDefault("x", "2")))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(defaultUpdatesOf(changes) === Map(Seq("s", "x") -> Some("2")))
  }

  test("SPARK-59269: diffSchemas - the existence default of an existing column is not updated") {
    // The existence default back-fills rows written before the column existed, so it must not
    // change once the column exists, even if the target schema carries a different one.
    val currentSchema = new StructType()
      .add(intWithDefault("score", "42").withExistenceDefaultValue("0"))
    val targetSchema = new StructType()
      .add(intWithDefault("score", "42").withExistenceDefaultValue("42"))

    assert(SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema).isEmpty)
  }

  test("SPARK-59269: diffSchemas - an added column's default is on the AddColumn with its " +
    "existence literal, or follows it as an update") {
    val currentSchema = new StructType()
      .add("id", IntegerType)
      .add("s", new StructType().add("x", IntegerType))
    val targetSchema = new StructType()
      .add("id", IntegerType)
      // An unfolded existence default that differs from the current one, so the literal can only
      // come from analyzing the existence default.
      .add(intWithDefault("withExists", "1 + 1").withExistenceDefaultValue("2 + 3"))
      .add(intWithDefault("currentOnly", "3"))
      .add("noDefault", IntegerType)
      .add("s", new StructType()
        .add("x", IntegerType)
        .add(intWithDefault("nestedCurrentOnly", "4")))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    val adds = changes.collect { case a: TableChange.AddColumn => a }
    val defaultsByColumn = adds.map(a => a.fieldNames().toSeq -> Option(a.defaultValue())).toMap
    assert(defaultsByColumn.keySet ===
      Set(Seq("withExists"), Seq("currentOnly"), Seq("noDefault"), Seq("s", "nestedCurrentOnly")))

    // Connectors are promised a literal on every default handed to alterTable on an AddColumn.
    adds.foreach { add =>
      assert(add.defaultValue() == null || add.defaultValue().getValue != null, s"add=$add")
    }

    val withExists = defaultsByColumn(Seq("withExists")).get
    assert(withExists.getSql === "1 + 1")
    assert(withExists.getValue.value() === 5)
    assert(withExists.getValue.dataType() === IntegerType)

    assert(defaultsByColumn(Seq("noDefault")).isEmpty)

    // A current-only default is set by an update that follows its AddColumn in the change list.
    assert(defaultsByColumn(Seq("currentOnly")).isEmpty)
    assert(defaultsByColumn(Seq("s", "nestedCurrentOnly")).isEmpty)
    assert(defaultUpdatesOf(changes) ===
      Map(Seq("currentOnly") -> Some("3"), Seq("s", "nestedCurrentOnly") -> Some("4")))
    Seq(Seq("currentOnly"), Seq("s", "nestedCurrentOnly")).foreach { path =>
      val addIndex = changes.indexWhere {
        case a: TableChange.AddColumn => a.fieldNames().toSeq == path
        case _ => false
      }
      val updateIndex = changes.indexWhere {
        case u: TableChange.UpdateColumnDefaultValue => u.fieldNames().toSeq == path
        case _ => false
      }
      assert(addIndex >= 0 && updateIndex > addIndex, s"path=$path changes=$changes")
    }
  }

  test("SPARK-59269: diffSchemas - a foldable default is sent as its SQL text") {
    // The catalog re-evaluates the current default on each write, so the text must be sent as
    // written rather than its value at diff time.
    val currentSchema = new StructType().add("d", DateType)
    val targetSchema = new StructType()
      .add(StructField("d", DateType).withCurrentDefaultValue("current_date()"))

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    assert(changes.length === 1, s"changes=$changes")
    assert(defaultUpdatesOf(changes) === Map(Seq("d") -> Some("current_date()")))
  }

  test("SPARK-59269: diffSchemas - a default that table creation would reject fails the diff") {
    val currentSchema = new StructType().add("id", IntegerType).add("b", IntegerType)
    Seq(
      // A misspelled function, a non-constant expression, and a reference to another column.
      ("current_dat()", "UNRESOLVED_EXPRESSION"),
      ("rand()", "NOT_CONSTANT"),
      ("id + 1", "UNRESOLVED_EXPRESSION")
    ).foreach { case (defaultSql, subclass) =>
      val targetSchema =
        new StructType().add("id", IntegerType).add(intWithDefault("b", defaultSql))
      val ex = intercept[AnalysisException] {
        SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
      }
      checkError(
        ex,
        condition = s"INVALID_DEFAULT_VALUE.$subclass",
        parameters = Map(
          "statement" -> "COLUMN ANALYSIS",
          "colName" -> "`b`",
          "defaultValue" -> defaultSql))

      // Creating a table with the same declared default fails the same way: a SQL column
      // definition stores a non-literal default's text as the existence default too.
      val creation = intercept[AnalysisException] {
        CatalogV2Util.structTypeToV2Columns(new StructType()
          .add(intWithDefault("b", defaultSql).withExistenceDefaultValue(defaultSql)))
      }
      assert(creation.getCondition === ex.getCondition)

      // An added column with that default is rejected the same way.
      val added = intercept[AnalysisException] {
        SchemaInferenceUtils.diffSchemas(new StructType().add("id", IntegerType), targetSchema)
      }
      assert(added.getCondition === ex.getCondition)
    }
  }

  test("SPARK-59269: diffSchemas - a default on a generated or identity column fails the diff") {
    val generated = StructField("g", IntegerType, metadata = new MetadataBuilder()
      .putString(GeneratedColumn.GENERATION_EXPRESSION_METADATA_KEY, "id + 1")
      .build())
    val identity = StructField("i", LongType, metadata = new MetadataBuilder()
      .putLong(IdentityColumn.IDENTITY_INFO_START, 1L)
      .putLong(IdentityColumn.IDENTITY_INFO_STEP, 1L)
      .putBoolean(IdentityColumn.IDENTITY_INFO_ALLOW_EXPLICIT_INSERT, false)
      .build())
    val currentSchema = new StructType().add("id", IntegerType).add(generated).add(identity)

    val generatedWithDefault = intercept[AnalysisException] {
      SchemaInferenceUtils.diffSchemas(
        currentSchema,
        new StructType().add("id", IntegerType).add(intWithDefault("g", "5")).add(identity))
    }
    checkError(
      generatedWithDefault,
      condition = "GENERATED_COLUMN_WITH_DEFAULT_VALUE",
      parameters = Map("colName" -> "g", "defaultValue" -> "5", "genExpr" -> "id + 1"))

    val identityWithDefault = intercept[AnalysisException] {
      SchemaInferenceUtils.diffSchemas(
        currentSchema,
        new StructType()
          .add("id", IntegerType)
          .add(generated)
          .add(StructField("i", LongType).withCurrentDefaultValue("5")))
    }
    checkError(
      identityWithDefault,
      condition = "IDENTITY_COLUMN_WITH_DEFAULT_VALUE",
      parameters = Map(
        "colName" -> "i",
        "defaultValue" -> "5",
        "identityColumnSpec" -> IdentityColumn.getIdentityInfo(identity).get.toString))
  }

  test("SPARK-59269: unchanged default stored in normalized form is not re-sent") {
    val today = java.time.LocalDate.now(
      java.time.ZoneId.of(spark.sessionState.conf.sessionLocalTimeZone))
    Seq(
      // (column type, current default, target default, expected default update)
      (IntegerType, "CAST(7 AS INT)", "7", None),
      (IntegerType, "7", "CAST(7 AS INT)", None),
      (IntegerType, "7", "8", Some("8")),
      // A stored default that does not analyze is compared by its text.
      (IntegerType, "'abc'", "7", Some("7")),
      // A default that reads the clock is compared by its text, not by its value at diff time.
      (DateType, "current_date()", s"DATE'$today'", Some(s"DATE'$today'"))
    ).foreach { case (dataType, currentDefault, targetDefault, expectedUpdate) =>
      val changes = SchemaInferenceUtils.diffSchemas(
        new StructType().add(StructField("v", dataType).withCurrentDefaultValue(currentDefault)),
        new StructType().add(StructField("v", dataType).withCurrentDefaultValue(targetDefault)))
      assert(
        defaultUpdatesOf(changes) === expectedUpdate.map(sql => Seq("v") -> Some(sql)).toMap,
        s"current=$currentDefault target=$targetDefault changes=$changes")
    }
  }

  test("SPARK-59269: type change re-validates an unchanged default") {
    val ex = intercept[AnalysisException] {
      SchemaInferenceUtils.diffSchemas(
        new StructType().add(StructField("b", StringType).withCurrentDefaultValue("'abc'")),
        new StructType().add(StructField("b", IntegerType).withCurrentDefaultValue("'abc'")))
    }
    checkError(
      ex,
      condition = "INVALID_DEFAULT_VALUE.DATA_TYPE",
      parameters = Map(
        "statement" -> "COLUMN ANALYSIS",
        "colName" -> "`b`",
        "defaultValue" -> "'abc'",
        "actualType" -> "\"STRING\"",
        "expectedType" -> "\"INT\""))
  }

  test("SPARK-59269: diffSchemas - DSv2 catalog applies emitted default value changes") {
    val currentSchema = new StructType()
      .add("id", IntegerType)
      .add(intWithDefault("changed", "0").withExistenceDefaultValue("0"))
      .add(intWithDefault("dropped", "1").withExistenceDefaultValue("1"))
    val targetSchema = new StructType()
      .add("id", IntegerType)
      .add(intWithDefault("changed", "42").withExistenceDefaultValue("0"))
      .add("dropped", IntegerType)
      .add(intWithDefault("added", "5").withExistenceDefaultValue("5"))
      .add(intWithDefault("addedCurrentOnly", "6"))

    val catalog = new InMemoryTableCatalog
    catalog.initialize("test", CaseInsensitiveStringMap.empty())
    val ident = Identifier.of(Array.empty, "t")
    catalog.createTable(ident, new TableInfo.Builder().withSchema(currentSchema).build())

    val changes = SchemaInferenceUtils.diffSchemas(currentSchema, targetSchema)
    val updated = CatalogV2Util.v2ColumnsToStructType(catalog.alterTable(ident, changes: _*)
      .columns())
    val defaults = updated.fields.map { f =>
      f.name -> ((f.getCurrentDefaultValue(), f.getExistenceDefaultValue()))
    }.toMap

    assert(defaults === Map(
      "id" -> ((None, None)),
      "changed" -> ((Some("42"), Some("0"))),
      "dropped" -> ((None, Some("1"))),
      "added" -> ((Some("5"), Some("5"))),
      "addedCurrentOnly" -> ((Some("6"), None))))
  }

  test("inferSchemaFromFlows folds a case-only column to the same spelling regardless of flow " +
    "order, even when identifier names contain dots") {
    // The merge order decides which spelling of a case-only-differing column survives, so it must
    // not depend on the incoming flow order (the nondeterministic flow-resolution completion
    // order). The two identifiers below differ only in where the dot falls, so a dot-joined sort
    // key would render them identical; sorting on the identifier parts keeps them distinct.
    val destination = TableIdentifier("t", Some("d"), Some("c"))
    val flowA = resolvedFlow(
      identifier = TableIdentifier("x", Some("a.b"), Some("c")),
      destination = destination,
      schema = new StructType().add("id", IntegerType).add("value", StringType))
    val flowB = resolvedFlow(
      identifier = TableIdentifier("b.x", Some("a"), Some("c")),
      destination = destination,
      schema = new StructType().add("id", IntegerType).add("Value", StringType))

    // The lower identifier (flowB: database "a" precedes "a.b") supplies the surviving spelling, in
    // either input order.
    val expected = new StructType().add("id", IntegerType).add("Value", StringType)
    Seq(Seq(flowA, flowB), Seq(flowB, flowA)).foreach { flows =>
      val inferred = SchemaInferenceUtils.inferSchemaFromFlows(
        tableIdentifier = destination,
        flows = flows,
        userSpecifiedSchema = None,
        sessionCaseSensitive = false)
      assert(inferred === expected, s"unexpected schema for input order $flows")
    }
  }
}

private[util] object TableChangeExtractors {
  /** Added columns as path -> (type, nullable, comment). */
  def addsOf(changes: Seq[TableChange]): Map[Seq[String], (DataType, Boolean, String)] =
    changes.collect {
      case ac: TableChange.AddColumn =>
        ac.fieldNames().toSeq -> ((ac.dataType(), ac.isNullable(), ac.comment()))
    }.toMap

  def deletesOf(changes: Seq[TableChange]): Set[Seq[String]] =
    changes.collect {
      case dc: TableChange.DeleteColumn => dc.fieldNames().toSeq
    }.toSet

  def typeUpdatesOf(changes: Seq[TableChange]): Map[Seq[String], DataType] =
    changes.collect {
      case tc: TableChange.UpdateColumnType =>
        tc.fieldNames().toSeq -> tc.newDataType()
    }.toMap

  def nullabilityUpdatesOf(changes: Seq[TableChange]): Map[Seq[String], Boolean] =
    changes.collect {
      case nc: TableChange.UpdateColumnNullability =>
        nc.fieldNames().toSeq -> nc.nullable()
    }.toMap

  def commentUpdatesOf(changes: Seq[TableChange]): Map[Seq[String], String] =
    changes.collect {
      case cc: TableChange.UpdateColumnComment =>
        cc.fieldNames().toSeq -> cc.newComment()
    }.toMap
}
