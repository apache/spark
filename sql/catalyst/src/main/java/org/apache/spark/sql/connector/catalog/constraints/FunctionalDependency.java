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

package org.apache.spark.sql.connector.catalog.constraints;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;

import org.apache.spark.SparkIllegalArgumentException;
import org.apache.spark.annotation.Evolving;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.SortDirection;

/**
 * A FUNCTIONAL DEPENDENCY constraint.
 * <p>
 * A FUNCTIONAL DEPENDENCY constraint declares that rows with equal values for all the
 * {@link #sources()} columns must have equal values for the {@link #target()} column. With several
 * source columns, only all of them together determine the target. Comparisons are null-safe
 * ({@code null} equals {@code null}).
 * <p>
 * When {@link #direction()} is set, which takes a single source column, the constraint also
 * declares an ordering relationship for any two rows ordered ascending by the source with nulls
 * first:
 * <ul>
 *   <li>{@link SortDirection#ASCENDING}: a smaller source value implies a smaller or equal target
 *       value (ordered ascending with nulls first).</li>
 *   <li>{@link SortDirection#DESCENDING}: a smaller source value implies a greater or equal target
 *       value (ordered descending with nulls last).</li>
 * </ul>
 * <p>
 * Spark doesn't enforce FUNCTIONAL DEPENDENCY constraints but can leverage trusted constraints
 * (valid, or unvalidated with {@link #rely()}) for query optimization such as shuffle and sort
 * elimination.
 *
 * @since 4.5.0
 */
@Evolving
public class FunctionalDependency extends BaseConstraint {

  private final NamedReference[] sources;
  private final NamedReference target;
  private final SortDirection direction;

  private FunctionalDependency(
      String name,
      NamedReference[] sources,
      NamedReference target,
      SortDirection direction,
      boolean enforced,
      ValidationStatus validationStatus,
      boolean rely) {
    super(name, enforced, validationStatus, rely);
    this.sources = sources;
    this.target = target;
    this.direction = direction;
  }

  /**
   * Returns the columns that together determine {@link #target()}.
   */
  public NamedReference[] sources() {
    return sources;
  }

  /**
   * Returns the determined column of this functional dependency.
   */
  public NamedReference target() {
    return target;
  }

  /**
   * Returns the ordering direction of {@link #target()} relative to the source column, or
   * {@code null} if no ordering relationship is declared.
   */
  public SortDirection direction() {
    return direction;
  }

  @Override
  protected String definition() {
    if (direction != null) {
      return String.format(
          "FUNCTIONAL DEPENDENCY (%s -> %s %s)", toDDL(sources), target, direction);
    } else {
      return String.format("FUNCTIONAL DEPENDENCY (%s -> %s)", toDDL(sources), target);
    }
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) return true;
    if (other == null || getClass() != other.getClass()) return false;
    FunctionalDependency that = (FunctionalDependency) other;
    return Objects.equals(name(), that.name()) &&
        Arrays.equals(sources, that.sources) &&
        Objects.equals(target, that.target) &&
        Objects.equals(direction, that.direction) &&
        enforced() == that.enforced() &&
        Objects.equals(validationStatus(), that.validationStatus()) &&
        rely() == that.rely();
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        name(), Arrays.hashCode(sources), target, direction, enforced(), validationStatus(),
        rely());
  }

  public static class Builder extends BaseConstraint.Builder<Builder, FunctionalDependency> {

    private final NamedReference[] sources;
    private final NamedReference target;
    private SortDirection direction;

    Builder(String name, NamedReference[] sources, NamedReference target) {
      super(name);
      this.sources = sources;
      this.target = target;
      enforced(false);
    }

    public Builder direction(SortDirection direction) {
      this.direction = direction;
      return self();
    }

    public SortDirection direction() {
      return direction;
    }

    @Override
    protected Builder self() {
      return this;
    }

    @Override
    public FunctionalDependency build() {
      if (sources == null || sources.length == 0) {
        throw new SparkIllegalArgumentException(
            "INTERNAL_ERROR",
            Map.of("message", "Source columns can't be null or empty in FUNCTIONAL DEPENDENCY"));
      }
      if (Arrays.stream(sources).anyMatch(Objects::isNull)) {
        throw new SparkIllegalArgumentException(
            "INTERNAL_ERROR",
            Map.of("message", "Source column can't be null in FUNCTIONAL DEPENDENCY"));
      }
      if (target == null) {
        throw new SparkIllegalArgumentException(
            "INTERNAL_ERROR",
            Map.of("message", "Target column can't be null in FUNCTIONAL DEPENDENCY"));
      }
      if (Arrays.asList(sources).contains(target)) {
        throw new SparkIllegalArgumentException(
            "INTERNAL_ERROR",
            Map.of("message", "Source and target columns must not be equal in " +
                "FUNCTIONAL DEPENDENCY"));
      }
      if (new HashSet<>(Arrays.asList(sources)).size() != sources.length) {
        throw new SparkIllegalArgumentException(
            "INTERNAL_ERROR",
            Map.of("message", "Source columns must not repeat in FUNCTIONAL DEPENDENCY"));
      }
      if (direction != null && sources.length > 1) {
        throw new SparkIllegalArgumentException(
            "INTERNAL_ERROR",
            Map.of("message", "An ordered FUNCTIONAL DEPENDENCY must have a single source column"));
      }
      return new FunctionalDependency(
          name(), sources, target, direction, enforced(), validationStatus(), rely());
    }
  }
}
