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

import java.util.Map;
import java.util.Objects;

import org.apache.spark.SparkIllegalArgumentException;
import org.apache.spark.annotation.Evolving;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.SortDirection;

/**
 * A FUNCTIONAL DEPENDENCY constraint.
 * <p>
 * A FUNCTIONAL DEPENDENCY constraint declares that rows with equal values for a {@link #source()}
 * column must have equal values for a {@link #target()} column. Comparisons are null-safe
 * ({@code null} equals {@code null}).
 * <p>
 * When {@link #direction()} is set, the constraint also declares an ordering relationship for any
 * two rows ordered ascending by {@link #source()} with nulls first:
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

  private final NamedReference source;
  private final NamedReference target;
  private final SortDirection direction;

  private FunctionalDependency(
      String name,
      NamedReference source,
      NamedReference target,
      SortDirection direction,
      boolean enforced,
      ValidationStatus validationStatus,
      boolean rely) {
    super(name, enforced, validationStatus, rely);
    this.source = source;
    this.target = target;
    this.direction = direction;
  }

  /**
   * Returns the determining column of this functional dependency.
   */
  public NamedReference source() {
    return source;
  }

  /**
   * Returns the determined column of this functional dependency.
   */
  public NamedReference target() {
    return target;
  }

  /**
   * Returns the ordering direction of {@link #target()} relative to {@link #source()}, or
   * {@code null} if no ordering relationship is declared.
   */
  public SortDirection direction() {
    return direction;
  }

  @Override
  protected String definition() {
    if (direction != null) {
      return String.format("FUNCTIONAL DEPENDENCY (%s -> %s %s)", source, target, direction);
    } else {
      return String.format("FUNCTIONAL DEPENDENCY (%s -> %s)", source, target);
    }
  }

  @Override
  public boolean equals(Object other) {
    if (this == other) return true;
    if (other == null || getClass() != other.getClass()) return false;
    FunctionalDependency that = (FunctionalDependency) other;
    return Objects.equals(name(), that.name()) &&
        Objects.equals(source, that.source) &&
        Objects.equals(target, that.target) &&
        Objects.equals(direction, that.direction) &&
        enforced() == that.enforced() &&
        Objects.equals(validationStatus(), that.validationStatus()) &&
        rely() == that.rely();
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        name(), source, target, direction, enforced(), validationStatus(), rely());
  }

  public static class Builder extends BaseConstraint.Builder<Builder, FunctionalDependency> {

    private final NamedReference source;
    private final NamedReference target;
    private SortDirection direction;

    Builder(String name, NamedReference source, NamedReference target) {
      super(name);
      this.source = source;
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
      if (source == null) {
        throw new SparkIllegalArgumentException(
            "INTERNAL_ERROR",
            Map.of("message", "Source column can't be null in FUNCTIONAL DEPENDENCY"));
      }
      if (target == null) {
        throw new SparkIllegalArgumentException(
            "INTERNAL_ERROR",
            Map.of("message", "Target column can't be null in FUNCTIONAL DEPENDENCY"));
      }
      if (source.equals(target)) {
        throw new SparkIllegalArgumentException(
            "INTERNAL_ERROR",
            Map.of("message", "Source and target columns must not be equal in " +
                "FUNCTIONAL DEPENDENCY"));
      }
      return new FunctionalDependency(
          name(), source, target, direction, enforced(), validationStatus(), rely());
    }
  }
}
