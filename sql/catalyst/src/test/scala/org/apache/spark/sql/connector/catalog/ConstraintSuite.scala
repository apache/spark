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

package org.apache.spark.sql.connector.catalog

import org.apache.spark.{SparkFunSuite, SparkIllegalArgumentException}
import org.apache.spark.sql.connector.catalog.constraints.{Constraint, FunctionalDependency}
import org.apache.spark.sql.connector.catalog.constraints.Constraint.ValidationStatus
import org.apache.spark.sql.connector.expressions.{Expression, FieldReference, LiteralValue, NamedReference}
import org.apache.spark.sql.connector.expressions.filter.Predicate
import org.apache.spark.sql.types.IntegerType

class ConstraintSuite extends SparkFunSuite {

  test("CHECK constraint toDDL") {
    val con1 = Constraint.check("con1")
      .predicateSql("id > 10")
      .enforced(true)
      .validationStatus(ValidationStatus.VALID)
      .rely(true)
      .build()
    assert(con1.toDDL == "CONSTRAINT con1 CHECK (id > 10) ENFORCED RELY")
    assert(con1.validationStatus() == ValidationStatus.VALID)

    val con2 = Constraint.check("con2")
      .predicateSql("a.`b.c`.d = 1")
      .predicate(
        new Predicate(
          "=",
          Array[Expression](
            FieldReference(Seq("a", "b.c", "d")),
            LiteralValue(1, IntegerType))))
      .enforced(false)
      .validationStatus(ValidationStatus.VALID)
      .rely(true)
      .build()
    assert(con2.toDDL == "CONSTRAINT con2 CHECK (a.`b.c`.d = 1) NOT ENFORCED RELY")
    assert(con2.validationStatus() == ValidationStatus.VALID)

    val con3 = Constraint.check("con3")
      .predicateSql("a.b.c <=> 1")
      .predicate(
        new Predicate(
          "<=>",
          Array[Expression](
            FieldReference(Seq("a", "b", "c")),
            LiteralValue(1, IntegerType))))
      .enforced(false)
      .validationStatus(ValidationStatus.INVALID)
      .rely(false)
      .build()
    assert(con3.toDDL == "CONSTRAINT con3 CHECK (a.b.c <=> 1) NOT ENFORCED NORELY")
    assert(con3.validationStatus() == ValidationStatus.INVALID)

    val con4 = Constraint.check("con4").predicateSql("a = 1").build()
    assert(con4.toDDL == "CONSTRAINT con4 CHECK (a = 1) ENFORCED NORELY")
    assert(con4.validationStatus() == ValidationStatus.UNVALIDATED)
  }

  test("CHECK constraint requires predicateSql") {
    // predicateSql is the canonical representation of a CHECK condition and must always be present,
    // even when a structured predicate is provided.
    val noCondition = Constraint.check("con1")
    val predicateOnly = Constraint.check("con2").predicate(
      new Predicate(
        "=",
        Array[Expression](FieldReference(Seq("a")), LiteralValue(1, IntegerType))))
    Seq(noCondition, predicateOnly).foreach { builder =>
      checkError(
        exception = intercept[SparkIllegalArgumentException](builder.build()),
        condition = "INTERNAL_ERROR",
        parameters = Map("message" -> "Predicate SQL can't be null in CHECK"))
    }
  }

  test("UNIQUE constraint toDDL") {
    val con1 = Constraint.unique(
        "con1",
        Array[NamedReference](FieldReference(Seq("a", "b", "c")), FieldReference(Seq("d"))))
      .enforced(false)
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()
    assert(con1.toDDL == "CONSTRAINT con1 UNIQUE (a.b.c, d) NOT ENFORCED RELY")
    assert(con1.validationStatus() == ValidationStatus.UNVALIDATED)

    val con2 = Constraint.unique(
        "con2",
        Array[NamedReference](FieldReference(Seq("a.b", "x", "y")), FieldReference(Seq("d"))))
      .enforced(false)
      .validationStatus(ValidationStatus.VALID)
      .rely(true)
      .build()
    assert(con2.toDDL == "CONSTRAINT con2 UNIQUE (`a.b`.x.y, d) NOT ENFORCED RELY")
    assert(con2.validationStatus() == ValidationStatus.VALID)
  }

  test("PRIMARY KEY constraint toDDL") {
    val pk1 = Constraint.primaryKey(
        "pk1",
        Array[NamedReference](FieldReference(Seq("a", "b", "c")), FieldReference(Seq("d"))))
      .enforced(true)
      .validationStatus(ValidationStatus.VALID)
      .rely(true)
      .build()
    assert(pk1.toDDL == "CONSTRAINT pk1 PRIMARY KEY (a.b.c, d) ENFORCED RELY")
    assert(pk1.validationStatus() == ValidationStatus.VALID)

    val pk2 = Constraint.primaryKey(
        "pk2",
        Array[NamedReference](FieldReference(Seq("x.y", "z")), FieldReference(Seq("id"))))
      .enforced(false)
      .validationStatus(ValidationStatus.INVALID)
      .rely(false)
      .build()
    assert(pk2.toDDL == "CONSTRAINT pk2 PRIMARY KEY (`x.y`.z, id) NOT ENFORCED NORELY")
    assert(pk2.validationStatus() == ValidationStatus.INVALID)
  }

  test("FOREIGN KEY constraint toDDL") {
    val fk1 = Constraint.foreignKey(
        "fk1",
        Array[NamedReference](FieldReference(Seq("col1")), FieldReference(Seq("col2"))),
        Identifier.of(Array("schema"), "table"),
        Array[NamedReference](FieldReference(Seq("ref_col1")), FieldReference(Seq("ref_col2"))))
      .enforced(true)
      .validationStatus(ValidationStatus.VALID)
      .rely(true)
      .build()
    assert(fk1.toDDL == "CONSTRAINT fk1 FOREIGN KEY (col1, col2) " +
      "REFERENCES schema.table (ref_col1, ref_col2) " +
      "ENFORCED RELY")
    assert(fk1.validationStatus() == ValidationStatus.VALID)

    val fk2 = Constraint.foreignKey(
        "fk2",
        Array[NamedReference](FieldReference(Seq("x.y", "z"))),
        Identifier.of(Array.empty[String], "other_table"),
        Array[NamedReference](FieldReference(Seq("other_id"))))
      .enforced(false)
      .validationStatus(ValidationStatus.INVALID)
      .rely(false)
      .build()
    assert(fk2.toDDL == "CONSTRAINT fk2 FOREIGN KEY (`x.y`.z) " +
      "REFERENCES other_table (other_id) " +
      "NOT ENFORCED NORELY")
    assert(fk2.validationStatus() == ValidationStatus.INVALID)
  }

  test("SPARK-60344: toDDL quotes the constraint name if needed") {
    val columns = Array[NamedReference](FieldReference(Seq("a")))
    val check = Constraint.check("c 1").predicateSql("a > 0").build()
    assert(check.toDDL == "CONSTRAINT `c 1` CHECK (a > 0) ENFORCED NORELY")
    val unique = Constraint.unique("uk-1", columns).build()
    assert(unique.toDDL == "CONSTRAINT `uk-1` UNIQUE (a) ENFORCED NORELY")
    val pk = Constraint.primaryKey("pk`1", columns).build()
    assert(pk.toDDL == "CONSTRAINT `pk``1` PRIMARY KEY (a) ENFORCED NORELY")
    val fk = Constraint.foreignKey(
      "fk.1", columns, Identifier.of(Array("ns"), "t"), columns).build()
    assert(fk.toDDL == "CONSTRAINT `fk.1` FOREIGN KEY (a) REFERENCES ns.t (a) ENFORCED NORELY")
  }

  test("FUNCTIONAL DEPENDENCY constraint toDDL and validation") {
    import org.apache.spark.sql.connector.expressions.SortDirection

    val fd1 = Constraint.functionalDependency(
        "fd_post_author",
        FieldReference(Seq("post_id")),
        FieldReference(Seq("user_id")))
      .validationStatus(ValidationStatus.UNVALIDATED)
      .rely(true)
      .build()
    assert(fd1.sources() === Array(FieldReference(Seq("post_id"))))
    assert(fd1.target() == FieldReference(Seq("user_id")))
    assert(fd1.direction() == null)
    assert(!fd1.enforced())
    assert(fd1.rely())
    assert(fd1.validationStatus() == ValidationStatus.UNVALIDATED)
    assert(fd1.toDDL ==
      "CONSTRAINT fd_post_author FUNCTIONAL DEPENDENCY (post_id -> user_id) NOT ENFORCED RELY")

    val fd2 = Constraint.functionalDependency(
        "fd_ts_date",
        FieldReference(Seq("ts")),
        FieldReference(Seq("dt")))
      .direction(SortDirection.ASCENDING)
      .validationStatus(ValidationStatus.VALID)
      .rely(false)
      .build()
    assert(fd2.direction() == SortDirection.ASCENDING)
    assert(fd2.toDDL ==
      "CONSTRAINT fd_ts_date FUNCTIONAL DEPENDENCY (ts -> dt ASC) NOT ENFORCED NORELY")

    val fd3 = Constraint.functionalDependency(
        "fd_ts_rev",
        FieldReference(Seq("ts")),
        FieldReference(Seq("rev_ts")))
      .direction(SortDirection.DESCENDING)
      .build()
    assert(fd3.direction() == SortDirection.DESCENDING)
    assert(fd3.toDDL ==
      "CONSTRAINT fd_ts_rev FUNCTIONAL DEPENDENCY (ts -> rev_ts DESC) NOT ENFORCED NORELY")

    checkError(
      exception = intercept[SparkIllegalArgumentException](
        Constraint.functionalDependency(
          "fd_same", FieldReference(Seq("a")), FieldReference(Seq("a"))).build()),
      condition = "INTERNAL_ERROR",
      parameters = Map(
        "message" -> "Source and target columns must not be equal in FUNCTIONAL DEPENDENCY"))
  }

  test("FUNCTIONAL DEPENDENCY constraint with several source columns") {
    import org.apache.spark.sql.connector.expressions.SortDirection

    def ref(name: String): NamedReference = FieldReference(Seq(name))
    def builder(sources: String*): FunctionalDependency.Builder =
      Constraint.functionalDependency("fd", sources.map(ref).toArray, ref("c"))

    val fd = builder("a", "b d").rely(true).build()
    assert(fd.sources() === Array(ref("a"), ref("b d")))
    assert(fd.toDDL == "CONSTRAINT fd FUNCTIONAL DEPENDENCY (a, `b d` -> c) NOT ENFORCED RELY")
    assert(fd == builder("a", "b d").rely(true).build())
    assert(fd.hashCode() == builder("a", "b d").rely(true).build().hashCode())
    assert(fd != builder("a").rely(true).build())
    assert(builder("a").build() ==
      Constraint.functionalDependency("fd", ref("a"), ref("c")).build())

    Seq(
      builder() -> "Source columns can't be null or empty in FUNCTIONAL DEPENDENCY",
      builder("a", "c") -> "Source and target columns must not be equal in FUNCTIONAL DEPENDENCY",
      builder("a", "b", "a") -> "Source columns must not repeat in FUNCTIONAL DEPENDENCY",
      builder("a", "b").direction(SortDirection.ASCENDING) ->
        "An ordered FUNCTIONAL DEPENDENCY must have a single source column"
    ).foreach { case (invalid, message) =>
      checkError(
        exception = intercept[SparkIllegalArgumentException](invalid.build()),
        condition = "INTERNAL_ERROR",
        parameters = Map("message" -> message))
    }
  }
}
