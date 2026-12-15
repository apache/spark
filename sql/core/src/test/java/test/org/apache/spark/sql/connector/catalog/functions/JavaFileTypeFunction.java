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
package test.org.apache.spark.sql.connector.catalog.functions;

import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.catalog.functions.BoundFunction;
import org.apache.spark.sql.connector.catalog.functions.ScalarFunction;
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/**
 * A V2 scalar function that takes a long and returns `resultType`, bound through a magic method.
 * Only its return type is used by the tests.
 */
public class JavaFileTypeFunction implements UnboundFunction {
  private final boolean staticMagic;
  private final DataType resultType;

  public JavaFileTypeFunction(boolean staticMagic, DataType resultType) {
    this.staticMagic = staticMagic;
    this.resultType = resultType;
  }

  @Override
  public String name() {
    return "file_fn";
  }

  @Override
  public String description() {
    return name();
  }

  @Override
  public BoundFunction bind(StructType inputType) {
    return staticMagic ? new StaticMagic(resultType) : new InstanceMagic(resultType);
  }

  private abstract static class Base implements ScalarFunction<Object> {
    private final DataType resultType;

    Base(DataType resultType) {
      this.resultType = resultType;
    }

    @Override
    public DataType[] inputTypes() {
      return new DataType[] { DataTypes.LongType };
    }

    @Override
    public DataType resultType() {
      return resultType;
    }

    @Override
    public String name() {
      return "file_fn";
    }
  }

  public static class StaticMagic extends Base {
    StaticMagic(DataType resultType) {
      super(resultType);
    }

    public static Object invoke(long input) {
      return null;
    }

    @Override
    public Object produceResult(InternalRow input) {
      return null;
    }
  }

  public static class InstanceMagic extends Base {
    InstanceMagic(DataType resultType) {
      super(resultType);
    }

    public Object invoke(long input) {
      return null;
    }

    @Override
    public Object produceResult(InternalRow input) {
      return null;
    }
  }
}
