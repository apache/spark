#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
import datetime
import decimal
import math
import unittest
import uuid
from unittest.mock import MagicMock

from pyspark.errors import PySparkTypeError, PySparkValueError
from pyspark.testing.connectutils import (
    PlanOnlyTestFixture,
    connect_requirement_message,
    should_test_connect,
)

if should_test_connect:
    import pyspark.sql.connect.proto as proto
    from pyspark.sql.connect.column import Column
    from pyspark.sql.connect.dataframe import DataFrame
    from pyspark.sql.connect.expressions import LiteralExpression
    from pyspark.sql.connect.functions import (
        bitmap_and,
        bitmap_andnot,
        bitmap_or,
        bitmap_xor,
        col,
        lit,
        max,
        min,
        sum,
    )
    from pyspark.sql.connect.observation import Observation
    from pyspark.sql.connect.plan import (
        CollectMetrics,
        Join,
        LogicalPlan,
        Read,
        SetOperation,
        WriteOperation,
    )
    from pyspark.sql.connect.readwriter import DataFrameReader
    from pyspark.sql.connect.streaming.readwriter import DataStreamReader
    from pyspark.sql.connect.types import (
        proto_schema_to_pyspark_data_type,
        pyspark_types_to_proto_types,
    )
    from pyspark.sql.types import (
        ArrayType,
        CharType,
        DoubleType,
        FileType,
        FloatType,
        IntegerType,
        MapType,
        StringType,
        StructField,
        StructType,
        TimestampLTZNanosType,
        TimestampNTZNanosType,
        VarcharType,
        VectorDataType,
    )


@unittest.skipIf(not should_test_connect, connect_requirement_message)
class SparkConnectPlanTests(PlanOnlyTestFixture):
    """These test cases exercise the interface to the proto plan
    generation but do not call Spark."""

    def test_char_varchar_collation_type_round_trip(self):
        data_types = [
            CharType(4),
            CharType(4, "UTF8_BINARY"),
            CharType(4, "UTF8_LCASE"),
            VarcharType(6),
            VarcharType(6, "UTF8_BINARY"),
            VarcharType(6, "UNICODE_CI"),
            StructType(
                [
                    StructField("c", CharType(4, "UTF8_LCASE")),
                    StructField("v", ArrayType(VarcharType(6, "UNICODE_CI"))),
                ]
            ),
        ]

        for data_type in data_types:
            proto_type = pyspark_types_to_proto_types(data_type)
            self.assertEqual(data_type, proto_schema_to_pyspark_data_type(proto_type))

        default_char = pyspark_types_to_proto_types(CharType(4)).char
        self.assertFalse(default_char.HasField("collation"))
        explicit_binary_char = pyspark_types_to_proto_types(CharType(4, "UTF8_BINARY")).char
        self.assertTrue(explicit_binary_char.HasField("collation"))
        self.assertEqual(explicit_binary_char.collation, "UTF8_BINARY")

    def test_sql_project(self):
        plan = self.connect.sql("SELECT 1")._plan.to_proto(self.connect)
        self.assertEqual(plan.root.sql.query, "SELECT 1")

    def test_bin_by(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        result = df.binBy("start", "end", lit(datetime.timedelta(minutes=5)), ["value"])
        plan = result._plan.to_proto(self.connect)
        node = plan.root.bin_by
        self.assertEqual(node.input.read.named_table.unparsed_identifier, self.tbl_name)
        self.assertEqual(node.range_start.unresolved_attribute.unparsed_identifier, "start")
        self.assertEqual(node.range_end.unresolved_attribute.unparsed_identifier, "end")
        self.assertEqual(node.bin_width.literal.day_time_interval, 300000000)
        self.assertEqual(len(node.distribute_uniform), 1)
        self.assertEqual(
            node.distribute_uniform[0].unresolved_attribute.unparsed_identifier, "value"
        )
        self.assertFalse(node.HasField("align_to"))
        self.assertFalse(node.HasField("bin_start_name"))
        self.assertFalse(node.HasField("bin_end_name"))
        self.assertFalse(node.HasField("bin_distribute_ratio_name"))

    def test_bin_by_optional_fields_and_bound_columns(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        result = df.binBy(
            df["start"],
            df["end"],
            lit(datetime.timedelta(minutes=5)),
            (df["value"], df["value2"]),
            alignTo=lit(None).cast("timestamp"),
            binStartName="bin.start",
            binEndName="bin`end",
            binDistributeRatioName="",
        )
        plan = result._plan.to_proto(self.connect)
        node = plan.root.bin_by
        for expression in [node.range_start, node.range_end, *node.distribute_uniform]:
            self.assertEqual(expression.unresolved_attribute.plan_id, df._plan._plan_id)
        self.assertEqual(len(node.distribute_uniform), 2)
        self.assertTrue(node.HasField("align_to"))
        self.assertTrue(node.align_to.cast.expr.literal.HasField("null"))
        self.assertEqual(node.bin_start_name, "bin.start")
        self.assertEqual(node.bin_end_name, "bin`end")
        self.assertTrue(node.HasField("bin_distribute_ratio_name"))
        self.assertEqual(node.bin_distribute_ratio_name, "")

    def test_simple_project(self):
        plan = self.connect.readTable(table_name=self.tbl_name)._plan.to_proto(self.connect)
        self.assertIsNotNone(plan.root, "Root relation must be set")
        self.assertIsNotNone(plan.root.read)

    def test_select_expr(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.selectExpr("col_a + 1", "col_b AS renamed")._plan.to_proto(self.connect)
        self.assertEqual(
            [
                expression.expression_string.expression
                for expression in plan.root.project.expressions
            ],
            ["col_a + 1", "col_b AS renamed"],
        )

    def test_aggregate(self):
        df = self.connect.readTable(table_name=self.tbl_name)

        plan = df.agg({"value": "sum"})._plan.to_proto(self.connect)
        aggregate = plan.root.aggregate
        self.assertEqual(aggregate.group_type, proto.Aggregate.GroupType.GROUP_TYPE_GROUPBY)
        self.assertEqual(len(aggregate.grouping_expressions), 0)
        self.assertEqual(
            aggregate.aggregate_expressions[0].unresolved_function.function_name, "sum"
        )

        plan = df.groupBy("key").agg(sum("value"))._plan.to_proto(self.connect)
        aggregate = plan.root.aggregate
        self.assertEqual(aggregate.group_type, proto.Aggregate.GroupType.GROUP_TYPE_GROUPBY)
        self.assertEqual(
            aggregate.grouping_expressions[0].unresolved_attribute.unparsed_identifier, "key"
        )

        plan = df.rollup("key").agg(sum("value"))._plan.to_proto(self.connect)
        self.assertEqual(
            plan.root.aggregate.group_type, proto.Aggregate.GroupType.GROUP_TYPE_ROLLUP
        )

        plan = df.cube("key").agg(sum("value"))._plan.to_proto(self.connect)
        self.assertEqual(plan.root.aggregate.group_type, proto.Aggregate.GroupType.GROUP_TYPE_CUBE)

        plan = (
            df.groupingSets([["key"], ["category"]], "key", "category")
            .agg(sum("value"))
            ._plan.to_proto(self.connect)
        )
        aggregate = plan.root.aggregate
        self.assertEqual(aggregate.group_type, proto.Aggregate.GroupType.GROUP_TYPE_GROUPING_SETS)
        self.assertEqual(
            [
                expression.unresolved_attribute.unparsed_identifier
                for grouping_set in aggregate.grouping_sets
                for expression in grouping_set.grouping_set
            ],
            ["key", "category"],
        )

    def test_bitmap_scalar_functions(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.select(
            bitmap_and(col("bytes"), col("bytes")),
            bitmap_or(col("bytes"), col("bytes")),
            bitmap_andnot(col("bytes"), col("bytes")),
            bitmap_xor(col("bytes"), col("bytes")),
        )._plan.to_proto(self.connect)
        function_names = [
            expression.unresolved_function.function_name
            for expression in plan.root.project.expressions
        ]
        self.assertEqual(function_names, ["bitmap_and", "bitmap_or", "bitmap_andnot", "bitmap_xor"])

    def test_join_using_columns(self):
        left_input = self.connect.readTable(table_name=self.tbl_name)
        right_input = self.connect.readTable(table_name=self.tbl_name)
        plan = left_input.join(other=right_input, on="join_column")._plan.to_proto(self.connect)
        self.assertEqual(len(plan.root.join.using_columns), 1)

        plan2 = left_input.join(other=right_input, on=["col1", "col2"])._plan.to_proto(self.connect)
        self.assertEqual(len(plan2.root.join.using_columns), 2)

    def test_join_condition(self):
        left_input = self.connect.readTable(table_name=self.tbl_name)
        right_input = self.connect.readTable(table_name=self.tbl_name)
        plan = left_input.join(
            other=right_input, on=left_input.name == right_input.name
        )._plan.to_proto(self.connect)
        self.assertIsNotNone(plan.root.join.join_condition)
        plan = left_input.join(
            other=right_input,
            on=[left_input.name == right_input.name, left_input.age == right_input.age],
        )._plan.to_proto(self.connect)
        self.assertIsNotNone(plan.root.join.join_condition)

    def test_as_of_join(self):
        left = self.connect.readTable(table_name=self.tbl_name)
        right = self.connect.readTable(table_name=self.tbl_name)
        plan = left._joinAsOf(
            right,
            "left_time",
            "right_time",
            on=["key1", "key2"],
            how="left",
            tolerance=lit(10),
            allowExactMatches=False,
            direction="forward",
        )._plan.to_proto(self.connect)
        as_of_join = plan.root.as_of_join
        self.assertTrue(as_of_join.HasField("left"))
        self.assertTrue(as_of_join.HasField("right"))
        self.assertEqual(
            as_of_join.left_as_of.unresolved_attribute.unparsed_identifier,
            "left_time",
        )
        self.assertEqual(
            as_of_join.right_as_of.unresolved_attribute.unparsed_identifier,
            "right_time",
        )
        self.assertEqual(as_of_join.using_columns, ["key1", "key2"])
        self.assertEqual(as_of_join.join_type, "left")
        self.assertEqual(as_of_join.tolerance.literal.integer, 10)
        self.assertFalse(as_of_join.allow_exact_matches)
        self.assertEqual(as_of_join.direction, "forward")

    def test_lateral_join(self):
        left = self.connect.readTable(table_name=self.tbl_name)
        right = self.connect.readTable(table_name=self.tbl_name)
        plan = left.lateralJoin(right, left.key == right.key, "left")._plan.to_proto(self.connect)
        lateral_join = plan.root.lateral_join
        self.assertTrue(lateral_join.HasField("left"))
        self.assertTrue(lateral_join.HasField("right"))
        self.assertTrue(lateral_join.HasField("join_condition"))
        self.assertEqual(lateral_join.join_type, proto.Join.JoinType.JOIN_TYPE_LEFT_OUTER)

    def test_nearest_by_join(self):
        left = self.connect.readTable(table_name=self.tbl_name)
        right = self.connect.readTable(table_name=self.tbl_name)
        plan = left.nearestByJoin(
            right,
            left.score - right.score,
            3,
            "exact",
            "distance",
            joinType="left",
        )._plan.to_proto(self.connect)
        nearest_by_join = plan.root.nearest_by_join
        self.assertTrue(nearest_by_join.HasField("left"))
        self.assertTrue(nearest_by_join.HasField("right"))
        self.assertEqual(nearest_by_join.ranking_expression.unresolved_function.function_name, "-")
        self.assertEqual(nearest_by_join.num_results, 3)
        self.assertEqual(nearest_by_join.join_type, "left")
        self.assertEqual(nearest_by_join.mode, "exact")
        self.assertEqual(nearest_by_join.direction, "distance")

    def test_crossjoin(self):
        # SPARK-41227: Test CrossJoin
        left_input = self.connect.readTable(table_name=self.tbl_name)
        right_input = self.connect.readTable(table_name=self.tbl_name)
        crossJoin_plan = left_input.crossJoin(other=right_input)._plan.to_proto(self.connect)
        join_plan = left_input.join(other=right_input, how="cross")._plan.to_proto(self.connect)
        self.assertEqual(
            crossJoin_plan.root.join.left.read.named_table,
            join_plan.root.join.left.read.named_table,
        )
        self.assertEqual(
            crossJoin_plan.root.join.right.read.named_table,
            join_plan.root.join.right.read.named_table,
        )
        self.assertEqual(
            crossJoin_plan.root.join.join_type,
            join_plan.root.join.join_type,
        )

    def test_zip(self):
        left_input = self.connect.readTable(table_name=self.tbl_name)
        right_input = self.connect.readTable(table_name=self.tbl_name)
        plan = left_input.zip(right_input)._plan.to_proto(self.connect)
        self.assertIsNotNone(plan.root.zip)
        self.assertEqual(
            plan.root.zip.left.read.named_table.unparsed_identifier,
            self.tbl_name,
        )
        self.assertEqual(
            plan.root.zip.right.read.named_table.unparsed_identifier,
            self.tbl_name,
        )

    def test_zip_with_index(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.zipWithIndex("row_id")._plan.to_proto(self.connect)
        expressions = plan.root.project.expressions
        self.assertTrue(expressions[0].HasField("unresolved_star"))
        self.assertEqual(expressions[1].alias.name, ["row_id"])
        self.assertEqual(
            expressions[1].alias.expr.unresolved_function.function_name,
            "distributed_sequence_id",
        )

    def test_filter(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.filter(df.col_name > 3)._plan.to_proto(self.connect)
        self.assertIsNotNone(plan.root.filter)
        self.assertTrue(
            isinstance(
                plan.root.filter.condition.unresolved_function, proto.Expression.UnresolvedFunction
            )
        )
        self.assertEqual(plan.root.filter.condition.unresolved_function.function_name, ">")
        self.assertEqual(len(plan.root.filter.condition.unresolved_function.arguments), 2)

    def test_filter_with_string_expr(self):
        """SPARK-41297: filter supports SQL expression"""
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.filter("id < 10")._plan.to_proto(self.connect)
        self.assertIsNotNone(plan.root.filter)
        self.assertIsNotNone(plan.root.filter.condition.expression_string)
        self.assertEqual(plan.root.filter.condition.expression_string.expression, "id < 10")

    def test_fill_na(self):
        # SPARK-41128: Test fill na
        df = self.connect.readTable(table_name=self.tbl_name)

        plan = df.fillna(value=1)._plan.to_proto(self.connect)
        self.assertEqual(len(plan.root.fill_na.values), 1)
        self.assertEqual(plan.root.fill_na.values[0].long, 1)
        self.assertEqual(plan.root.fill_na.cols, [])

        plan = df.na.fill(value="xyz")._plan.to_proto(self.connect)
        self.assertEqual(len(plan.root.fill_na.values), 1)
        self.assertEqual(plan.root.fill_na.values[0].string, "xyz")
        self.assertEqual(plan.root.fill_na.cols, [])

        plan = df.na.fill(value="xyz", subset=["col_a", "col_b"])._plan.to_proto(self.connect)
        self.assertEqual(len(plan.root.fill_na.values), 1)
        self.assertEqual(plan.root.fill_na.values[0].string, "xyz")
        self.assertEqual(plan.root.fill_na.cols, ["col_a", "col_b"])

        plan = df.na.fill(value=True, subset=("col_a", "col_b", "col_c"))._plan.to_proto(
            self.connect
        )
        self.assertEqual(len(plan.root.fill_na.values), 1)
        self.assertEqual(plan.root.fill_na.values[0].boolean, True)
        self.assertEqual(plan.root.fill_na.cols, ["col_a", "col_b", "col_c"])

        plan = df.fillna({"col_a": 1.5, "col_b": "abc"})._plan.to_proto(self.connect)
        self.assertEqual(len(plan.root.fill_na.values), 2)
        self.assertEqual(plan.root.fill_na.values[0].double, 1.5)
        self.assertEqual(plan.root.fill_na.values[1].string, "abc")
        self.assertEqual(plan.root.fill_na.cols, ["col_a", "col_b"])

    def test_drop_na(self):
        # SPARK-41148: Test drop na
        df = self.connect.readTable(table_name=self.tbl_name)

        plan = df.dropna()._plan.to_proto(self.connect)
        self.assertEqual(plan.root.drop_na.cols, [])
        self.assertEqual(plan.root.drop_na.HasField("min_non_nulls"), False)

        plan = df.na.drop(thresh=2, subset=("col_a", "col_b"))._plan.to_proto(self.connect)
        self.assertEqual(plan.root.drop_na.cols, ["col_a", "col_b"])
        self.assertEqual(plan.root.drop_na.min_non_nulls, 2)

        plan = df.dropna(how="all", subset="col_c")._plan.to_proto(self.connect)
        self.assertEqual(plan.root.drop_na.cols, ["col_c"])
        self.assertEqual(plan.root.drop_na.min_non_nulls, 1)

    def test_replace(self):
        # SPARK-41315: Test replace
        df = self.connect.readTable(table_name=self.tbl_name)

        plan = df.replace(10, 20)._plan.to_proto(self.connect)
        self.assertEqual(plan.root.replace.cols, [])
        self.assertEqual(plan.root.replace.replacements[0].old_value.double, 10.0)
        self.assertEqual(plan.root.replace.replacements[0].new_value.double, 20.0)

        plan = df.na.replace((1, 2, 3), (4, 5, 6), subset=("col_a", "col_b"))._plan.to_proto(
            self.connect
        )
        self.assertEqual(plan.root.replace.cols, ["col_a", "col_b"])
        self.assertEqual(plan.root.replace.replacements[0].old_value.double, 1.0)
        self.assertEqual(plan.root.replace.replacements[0].new_value.double, 4.0)
        self.assertEqual(plan.root.replace.replacements[1].old_value.double, 2.0)
        self.assertEqual(plan.root.replace.replacements[1].new_value.double, 5.0)
        self.assertEqual(plan.root.replace.replacements[2].old_value.double, 3.0)
        self.assertEqual(plan.root.replace.replacements[2].new_value.double, 6.0)

        plan = df.replace(["Alice", "Bob"], ["A", "B"], subset="col_x")._plan.to_proto(self.connect)
        self.assertEqual(plan.root.replace.cols, ["col_x"])
        self.assertEqual(plan.root.replace.replacements[0].old_value.string, "Alice")
        self.assertEqual(plan.root.replace.replacements[0].new_value.string, "A")
        self.assertEqual(plan.root.replace.replacements[1].old_value.string, "Bob")
        self.assertEqual(plan.root.replace.replacements[1].new_value.string, "B")

    def test_unpivot(self):
        df = self.connect.readTable(table_name=self.tbl_name)

        plan = (
            df.filter(df.col_name > 3)
            .unpivot(["id"], ["name"], "variable", "value")
            ._plan.to_proto(self.connect)
        )
        self.assertTrue(all(isinstance(c, proto.Expression) for c in plan.root.unpivot.ids))
        self.assertEqual(plan.root.unpivot.ids[0].unresolved_attribute.unparsed_identifier, "id")
        self.assertEqual(plan.root.unpivot.HasField("values"), True)
        self.assertTrue(
            all(isinstance(c, proto.Expression) for c in plan.root.unpivot.values.values)
        )
        self.assertEqual(
            plan.root.unpivot.values.values[0].unresolved_attribute.unparsed_identifier, "name"
        )
        self.assertEqual(plan.root.unpivot.variable_column_name, "variable")
        self.assertEqual(plan.root.unpivot.value_column_name, "value")

        plan = (
            df.filter(df.col_name > 3)
            .unpivot(["id"], None, "variable", "value")
            ._plan.to_proto(self.connect)
        )
        self.assertEqual(len(plan.root.unpivot.ids), 1)
        self.assertTrue(all(isinstance(c, proto.Expression) for c in plan.root.unpivot.ids))
        self.assertEqual(plan.root.unpivot.ids[0].unresolved_attribute.unparsed_identifier, "id")
        self.assertEqual(plan.root.unpivot.HasField("values"), False)
        self.assertEqual(plan.root.unpivot.variable_column_name, "variable")
        self.assertEqual(plan.root.unpivot.value_column_name, "value")

    def test_melt(self):
        df = self.connect.readTable(table_name=self.tbl_name)

        plan = (
            df.filter(df.col_name > 3)
            .melt(["id"], ["name"], "variable", "value")
            ._plan.to_proto(self.connect)
        )
        self.assertTrue(all(isinstance(c, proto.Expression) for c in plan.root.unpivot.ids))
        self.assertEqual(plan.root.unpivot.ids[0].unresolved_attribute.unparsed_identifier, "id")
        self.assertEqual(plan.root.unpivot.HasField("values"), True)
        self.assertTrue(
            all(isinstance(c, proto.Expression) for c in plan.root.unpivot.values.values)
        )
        self.assertEqual(
            plan.root.unpivot.values.values[0].unresolved_attribute.unparsed_identifier, "name"
        )
        self.assertEqual(plan.root.unpivot.variable_column_name, "variable")
        self.assertEqual(plan.root.unpivot.value_column_name, "value")

        plan = (
            df.filter(df.col_name > 3)
            .melt(["id"], [], "variable", "value")
            ._plan.to_proto(self.connect)
        )
        self.assertEqual(len(plan.root.unpivot.ids), 1)
        self.assertTrue(all(isinstance(c, proto.Expression) for c in plan.root.unpivot.ids))
        self.assertEqual(plan.root.unpivot.ids[0].unresolved_attribute.unparsed_identifier, "id")
        self.assertEqual(plan.root.unpivot.HasField("values"), True)
        self.assertEqual(len(plan.root.unpivot.values.values), 0)
        self.assertEqual(plan.root.unpivot.variable_column_name, "variable")
        self.assertEqual(plan.root.unpivot.value_column_name, "value")

    def test_random_split(self):
        # SPARK-41440: test randomSplit(weights, seed).
        from typing import List

        df = self.connect.readTable(table_name=self.tbl_name)

        def checkRelations(relations: List["DataFrame"]):
            self.assertEqual(len(relations), 3)

            plan = relations[0]._plan.to_proto(self.connect)
            self.assertEqual(plan.root.sample.lower_bound, 0.0)
            self.assertEqual(plan.root.sample.upper_bound, 0.16666666666666666)
            self.assertEqual(plan.root.sample.with_replacement, False)
            self.assertEqual(plan.root.sample.HasField("seed"), True)
            self.assertEqual(plan.root.sample.deterministic_order, True)

            plan = relations[1]._plan.to_proto(self.connect)
            self.assertEqual(plan.root.sample.lower_bound, 0.16666666666666666)
            self.assertEqual(plan.root.sample.upper_bound, 0.5)
            self.assertEqual(plan.root.sample.with_replacement, False)
            self.assertEqual(plan.root.sample.HasField("seed"), True)
            self.assertEqual(plan.root.sample.deterministic_order, True)

            plan = relations[2]._plan.to_proto(self.connect)
            self.assertEqual(plan.root.sample.lower_bound, 0.5)
            self.assertEqual(plan.root.sample.upper_bound, 1.0)
            self.assertEqual(plan.root.sample.with_replacement, False)
            self.assertEqual(plan.root.sample.HasField("seed"), True)
            self.assertEqual(plan.root.sample.deterministic_order, True)

        relations = df.filter(df.col_name > 3).randomSplit([1.0, 2.0, 3.0], 1)
        checkRelations(relations)

        relations = df.filter(df.col_name > 3).randomSplit([1.0, 2.0, 3.0])
        checkRelations(relations)

    def test_observe(self):
        # SPARK-41527: test DataFrame.observe()
        df = self.connect.readTable(table_name=self.tbl_name)

        plan = (
            df.filter(df.col_name > 3)
            .observe("my_metric", min("id"), max("id"), sum("id"))
            ._plan.to_proto(self.connect)
        )
        self.assertEqual(plan.root.collect_metrics.name, "my_metric")
        self.assertTrue(
            all(isinstance(c, proto.Expression) for c in plan.root.collect_metrics.metrics)
        )
        self.assertEqual(
            plan.root.collect_metrics.metrics[0].unresolved_function.function_name, "min"
        )
        self.assertTrue(
            len(plan.root.collect_metrics.metrics[0].unresolved_function.arguments) == 1
        )
        self.assertTrue(
            all(
                isinstance(c, proto.Expression)
                for c in plan.root.collect_metrics.metrics[0].unresolved_function.arguments
            )
        )
        self.assertEqual(
            plan.root.collect_metrics.metrics[0]
            .unresolved_function.arguments[0]
            .unresolved_attribute.unparsed_identifier,
            "id",
        )

        from pyspark.sql.connect.observation import Observation

        class MockDF(DataFrame):
            def __init__(self, df: DataFrame):
                super().__init__(df._plan, df._session)

            @property
            def isStreaming(self) -> bool:
                return False

        plan = (
            MockDF(df.filter(df.col_name > 3))
            .observe(Observation("my_metric"), min("id"), max("id"), sum("id"))
            ._plan.to_proto(self.connect)
        )
        self.assertEqual(plan.root.collect_metrics.name, "my_metric")
        self.assertTrue(
            all(isinstance(c, proto.Expression) for c in plan.root.collect_metrics.metrics)
        )
        self.assertEqual(
            plan.root.collect_metrics.metrics[0].unresolved_function.function_name, "min"
        )
        self.assertTrue(
            len(plan.root.collect_metrics.metrics[0].unresolved_function.arguments) == 1
        )
        self.assertTrue(
            all(
                isinstance(c, proto.Expression)
                for c in plan.root.collect_metrics.metrics[0].unresolved_function.arguments
            )
        )
        self.assertEqual(
            plan.root.collect_metrics.metrics[0]
            .unresolved_function.arguments[0]
            .unresolved_attribute.unparsed_identifier,
            "id",
        )

    def test_summary(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.filter(df.col_name > 3).summary()._plan.to_proto(self.connect)
        self.assertEqual(plan.root.summary.statistics, [])

        plan = (
            df.filter(df.col_name > 3)
            .summary("count", "mean", "stddev", "min", "25%")
            ._plan.to_proto(self.connect)
        )
        self.assertEqual(
            plan.root.summary.statistics,
            ["count", "mean", "stddev", "min", "25%"],
        )

    def test_describe(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.filter(df.col_name > 3).describe()._plan.to_proto(self.connect)
        self.assertEqual(plan.root.describe.cols, [])

        plan = df.filter(df.col_name > 3).describe("col_a", "col_b")._plan.to_proto(self.connect)
        self.assertEqual(
            plan.root.describe.cols,
            ["col_a", "col_b"],
        )

    def test_crosstab(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.filter(df.col_name > 3).crosstab("col_a", "col_b")._plan.to_proto(self.connect)
        self.assertEqual(plan.root.crosstab.col1, "col_a")
        self.assertEqual(plan.root.crosstab.col2, "col_b")

        plan = df.stat.crosstab("col_a", "col_b")._plan.to_proto(self.connect)
        self.assertEqual(plan.root.crosstab.col1, "col_a")
        self.assertEqual(plan.root.crosstab.col2, "col_b")

    def test_freqItems(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = (
            df.filter(df.col_name > 3).freqItems(["col_a", "col_b"], 1)._plan.to_proto(self.connect)
        )
        self.assertEqual(plan.root.freq_items.cols, ["col_a", "col_b"])
        self.assertEqual(plan.root.freq_items.support, 1)
        plan = df.filter(df.col_name > 3).freqItems(["col_a", "col_b"])._plan.to_proto(self.connect)
        self.assertEqual(plan.root.freq_items.cols, ["col_a", "col_b"])
        self.assertEqual(plan.root.freq_items.support, 0.01)

        plan = df.stat.freqItems(["col_a", "col_b"], 1)._plan.to_proto(self.connect)
        self.assertEqual(plan.root.freq_items.cols, ["col_a", "col_b"])
        self.assertEqual(plan.root.freq_items.support, 1)
        plan = df.stat.freqItems(["col_a", "col_b"])._plan.to_proto(self.connect)
        self.assertEqual(plan.root.freq_items.cols, ["col_a", "col_b"])
        self.assertEqual(plan.root.freq_items.support, 0.01)

    def test_limit(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        limit_plan = df.limit(10)._plan.to_proto(self.connect)
        self.assertEqual(limit_plan.root.limit.limit, 10)

    def test_offset(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        offset_plan = df.offset(10)._plan.to_proto(self.connect)
        self.assertEqual(offset_plan.root.offset.offset, 10)

    def test_sample(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.filter(df.col_name > 3).sample(fraction=0.3)._plan.to_proto(self.connect)
        self.assertEqual(plan.root.sample.lower_bound, 0.0)
        self.assertEqual(plan.root.sample.upper_bound, 0.3)
        self.assertEqual(plan.root.sample.with_replacement, False)
        self.assertEqual(plan.root.sample.HasField("seed"), True)
        self.assertEqual(plan.root.sample.deterministic_order, False)

        plan = (
            df.filter(df.col_name > 3)
            .sample(withReplacement=True, fraction=0.4, seed=-1)
            ._plan.to_proto(self.connect)
        )
        self.assertEqual(plan.root.sample.lower_bound, 0.0)
        self.assertEqual(plan.root.sample.upper_bound, 0.4)
        self.assertEqual(plan.root.sample.with_replacement, True)
        self.assertEqual(plan.root.sample.seed, -1)
        self.assertEqual(plan.root.sample.deterministic_order, False)

    def test_sample_method(self):
        # SPARK-56503
        df = self.connect.readTable(table_name=self.tbl_name)
        unspecified = proto.Sample.SampleMethod.SAMPLE_METHOD_UNSPECIFIED

        for method in ["system", "SYSTEM", "System"]:
            plan = df.sample(fraction=0.3, sampleMethod=method)._plan.to_proto(self.connect)
            self.assertEqual(
                plan.root.sample.sample_method, proto.Sample.SampleMethod.SAMPLE_METHOD_SYSTEM
            )
            self.assertEqual(plan.root.sample.lower_bound, 0.0)
            self.assertEqual(plan.root.sample.upper_bound, 0.3)
            self.assertEqual(plan.root.sample.with_replacement, False)
            self.assertEqual(plan.root.sample.deterministic_order, False)
            # Like the other samples of this client, the seed is generated by the client, so
            # that every execution of the DataFrame picks the same sample.
            self.assertTrue(plan.root.sample.HasField("seed"))
            self.assertGreaterEqual(plan.root.sample.seed, 0)

        # The sample method is left unset for BERNOULLI, so the plan is the same as the one of a
        # sample without a sample method, and also runs on servers that predate it.
        for method in ["bernoulli", "BERNOULLI", None]:
            plan = df.sample(0.3, 5, sampleMethod=method)._plan.to_proto(self.connect)
            self.assertEqual(plan.root.sample.sample_method, unspecified)
            self.assertEqual(
                plan.root.sample, df.sample(0.3, 5)._plan.to_proto(self.connect).root.sample
            )
        for sampled in [
            df.sample(0.3),
            df.sample(fraction=0.3, seed=1),
            df.sample(withReplacement=True, fraction=0.3),
        ]:
            self.assertEqual(
                sampled._plan.to_proto(self.connect).root.sample.sample_method, unspecified
            )

    def test_sort(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.filter(df.col_name > 3).sort("col_a", "col_b")._plan.to_proto(self.connect)
        self.assertEqual(
            [f.child.unresolved_attribute.unparsed_identifier for f in plan.root.sort.order],
            ["col_a", "col_b"],
        )
        self.assertEqual(plan.root.sort.is_global, True)
        self.assertEqual(
            plan.root.sort.order[0].direction,
            proto.Expression.SortOrder.SortDirection.SORT_DIRECTION_ASCENDING,
        )
        self.assertEqual(
            plan.root.sort.order[0].direction,
            proto.Expression.SortOrder.NullOrdering.SORT_NULLS_FIRST,
        )
        self.assertEqual(
            plan.root.sort.order[1].direction,
            proto.Expression.SortOrder.SortDirection.SORT_DIRECTION_ASCENDING,
        )
        self.assertEqual(
            plan.root.sort.order[1].direction,
            proto.Expression.SortOrder.NullOrdering.SORT_NULLS_FIRST,
        )

        plan = df.filter(df.col_name > 3).orderBy("col_a", "col_b")._plan.to_proto(self.connect)
        self.assertEqual(
            [f.child.unresolved_attribute.unparsed_identifier for f in plan.root.sort.order],
            ["col_a", "col_b"],
        )
        self.assertEqual(plan.root.sort.is_global, True)

        plan = (
            df.filter(df.col_name > 3)
            .sortWithinPartitions(df.col_a.desc(), df.col_b.asc())
            ._plan.to_proto(self.connect)
        )
        self.assertEqual(
            [f.child.unresolved_attribute.unparsed_identifier for f in plan.root.sort.order],
            ["col_a", "col_b"],
        )
        self.assertEqual(plan.root.sort.is_global, False)
        self.assertEqual(
            plan.root.sort.order[0].direction,
            proto.Expression.SortOrder.SortDirection.SORT_DIRECTION_DESCENDING,
        )
        self.assertEqual(
            plan.root.sort.order[0].direction,
            proto.Expression.SortOrder.NullOrdering.SORT_NULLS_LAST,
        )
        self.assertEqual(
            plan.root.sort.order[1].direction,
            proto.Expression.SortOrder.SortDirection.SORT_DIRECTION_ASCENDING,
        )
        self.assertEqual(
            plan.root.sort.order[1].direction,
            proto.Expression.SortOrder.NullOrdering.SORT_NULLS_FIRST,
        )

    def test_drop(self):
        # SPARK-41169: test drop
        df = self.connect.readTable(table_name=self.tbl_name)

        plan = df.filter(df.col_name > 3).drop("col_a", "col_b")._plan.to_proto(self.connect)
        self.assertEqual(
            plan.root.drop.column_names,
            ["col_a", "col_b"],
        )

        plan = df.filter(df.col_name > 3).drop(df.col_x, "col_b")._plan.to_proto(self.connect)
        self.assertEqual(
            [f.unresolved_attribute.unparsed_identifier for f in plan.root.drop.columns],
            ["col_x"],
        )
        self.assertEqual(
            plan.root.drop.column_names,
            ["col_b"],
        )

    def test_deduplicate(self):
        df = self.connect.readTable(table_name=self.tbl_name)

        distinct_plan = df.distinct()._plan.to_proto(self.connect)
        self.assertTrue(distinct_plan.root.deduplicate.HasField("input"), "input must be set")

        self.assertEqual(distinct_plan.root.deduplicate.all_columns_as_keys, True)
        self.assertEqual(len(distinct_plan.root.deduplicate.column_names), 0)

        deduplicate_on_all_columns_plan = df.dropDuplicates()._plan.to_proto(self.connect)
        self.assertEqual(deduplicate_on_all_columns_plan.root.deduplicate.all_columns_as_keys, True)
        self.assertEqual(len(deduplicate_on_all_columns_plan.root.deduplicate.column_names), 0)

        deduplicate_on_all_columns_plan = df.drop_duplicates()._plan.to_proto(self.connect)
        self.assertEqual(deduplicate_on_all_columns_plan.root.deduplicate.all_columns_as_keys, True)
        self.assertEqual(len(deduplicate_on_all_columns_plan.root.deduplicate.column_names), 0)

        deduplicate_on_subset_columns_plan = df.dropDuplicates(["name", "height"])._plan.to_proto(
            self.connect
        )
        self.assertEqual(
            deduplicate_on_subset_columns_plan.root.deduplicate.all_columns_as_keys, False
        )
        self.assertEqual(len(deduplicate_on_subset_columns_plan.root.deduplicate.column_names), 2)

        within_watermark_plan = df.dropDuplicatesWithinWatermark(["name"])._plan.to_proto(
            self.connect
        )
        self.assertTrue(within_watermark_plan.root.deduplicate.within_watermark)
        self.assertEqual(within_watermark_plan.root.deduplicate.column_names, ["name"])

    def test_relation_alias(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.alias("table_alias")._plan.to_proto(self.connect)
        self.assertEqual(plan.root.subquery_alias.alias, "table_alias")
        self.assertIsNotNone(plan.root.subquery_alias.input)

    def test_range(self):
        plan = self.connect.range(start=10, end=20, step=3, num_partitions=4)._plan.to_proto(
            self.connect
        )
        self.assertEqual(plan.root.range.start, 10)
        self.assertEqual(plan.root.range.end, 20)
        self.assertEqual(plan.root.range.step, 3)
        self.assertEqual(plan.root.range.num_partitions, 4)

        plan = self.connect.range(start=10, end=20)._plan.to_proto(self.connect)
        self.assertEqual(plan.root.range.start, 10)
        self.assertEqual(plan.root.range.end, 20)
        self.assertEqual(plan.root.range.step, 1)
        self.assertFalse(plan.root.range.HasField("num_partitions"))

    def test_datasource_read(self):
        reader = DataFrameReader(self.connect)
        df = reader.load(path="test_path", format="text", schema="id INT", op1="opv", op2="opv2")
        plan = df._plan.to_proto(self.connect)
        data_source = plan.root.read.data_source
        self.assertEqual(data_source.format, "text")
        self.assertEqual(data_source.schema, "id INT")
        self.assertEqual(len(data_source.options), 2)
        self.assertEqual(data_source.options.get("op1"), "opv")
        self.assertEqual(data_source.options.get("op2"), "opv2")
        self.assertEqual(len(data_source.paths), 1)
        self.assertEqual(data_source.paths[0], "test_path")

    def test_streaming_table_source_name(self):
        for source_name in (None, "orders_source"):
            with self.subTest(source_name=source_name):
                reader = DataStreamReader(self.connect).option("maxFilesPerTrigger", "1")
                if source_name is not None:
                    reader.name(source_name)
                plan = reader.table("db.orders")._plan.to_proto(self.connect)
                self.assertTrue(plan.root.read.is_streaming)
                named_table = plan.root.read.named_table
                self.assertEqual(named_table.unparsed_identifier, "db.orders")
                self.assertEqual(dict(named_table.options), {"maxFilesPerTrigger": "1"})
                self.assertEqual(named_table.HasField("source_name"), source_name is not None)
                if source_name is not None:
                    self.assertEqual(named_table.source_name, source_name)
                self.assertEqual(proto.Plan.FromString(plan.SerializeToString()), plan)

        batch_plan = DataFrameReader(self.connect).table("db.orders")._plan.to_proto(self.connect)
        self.assertFalse(batch_plan.root.read.is_streaming)
        self.assertFalse(batch_plan.root.read.named_table.HasField("source_name"))

    def test_reader_options_case_insensitive(self):
        reader = DataFrameReader(self.connect)
        df = (
            reader.option("versionAsOf", 0)
            .option("versionasof", 1)
            .option("versionAsOf", 2)
            .table("myTable")
        )
        options = df._plan.to_proto(self.connect).root.read.named_table.options
        self.assertEqual(dict(options), {"versionAsOf": "2"})

        reader = DataFrameReader(self.connect)
        df = reader.option("header", False).option("HEADER", True).load(format="csv")
        options = df._plan.to_proto(self.connect).root.read.data_source.options
        self.assertEqual(dict(options), {"HEADER": "true"})

    def test_relation_changes(self):
        reader = DataFrameReader(self.connect)
        df = reader.option("startingVersion", "1").option("endingVersion", "5").changes("myTable")
        plan = df._plan.to_proto(self.connect)
        relation_changes = plan.root.relation_changes
        self.assertEqual(relation_changes.unparsed_identifier, "myTable")
        self.assertEqual(relation_changes.options.get("startingVersion"), "1")
        self.assertEqual(relation_changes.options.get("endingVersion"), "5")
        self.assertFalse(relation_changes.is_streaming)

    def test_relation_changes_no_options(self):
        reader = DataFrameReader(self.connect)
        df = reader.changes("catalog.schema.myTable")
        plan = df._plan.to_proto(self.connect)
        relation_changes = plan.root.relation_changes
        self.assertEqual(relation_changes.unparsed_identifier, "catalog.schema.myTable")
        self.assertEqual(len(relation_changes.options), 0)
        self.assertFalse(relation_changes.is_streaming)

    def test_relation_changes_with_timestamp_options(self):
        reader = DataFrameReader(self.connect)
        df = (
            reader.option("startingTimestamp", "2024-01-01T00:00:00Z")
            .option("endingTimestamp", "2024-06-01T00:00:00Z")
            .changes("myTable")
        )
        plan = df._plan.to_proto(self.connect)
        relation_changes = plan.root.relation_changes
        self.assertEqual(relation_changes.options.get("startingTimestamp"), "2024-01-01T00:00:00Z")
        self.assertEqual(relation_changes.options.get("endingTimestamp"), "2024-06-01T00:00:00Z")

    def test_relation_changes_oneof_is_relation_changes(self):
        reader = DataFrameReader(self.connect)
        df = reader.option("startingVersion", "1").changes("myTable")
        plan = df._plan.to_proto(self.connect)
        self.assertEqual(plan.root.WhichOneof("rel_type"), "relation_changes")

    def test_relation_changes_streaming(self):
        from pyspark.sql.connect.plan import RelationChanges

        plan = RelationChanges("myTable", {"startingVersion": "10"}, is_streaming=True).plan(
            self.connect
        )
        relation_changes = plan.relation_changes
        self.assertEqual(relation_changes.unparsed_identifier, "myTable")
        self.assertEqual(relation_changes.options.get("startingVersion"), "10")
        self.assertTrue(relation_changes.is_streaming)

    def test_relation_changes_streaming_via_stream_reader(self):
        from pyspark.sql.connect.streaming.readwriter import DataStreamReader

        reader = DataStreamReader(self.connect)
        df = reader.option("startingVersion", "1").changes("myTable")
        plan = df._plan.to_proto(self.connect)
        relation_changes = plan.root.relation_changes
        self.assertEqual(relation_changes.unparsed_identifier, "myTable")
        self.assertEqual(relation_changes.options.get("startingVersion"), "1")
        self.assertTrue(relation_changes.is_streaming)

    def test_relation_changes_plan_print(self):
        from pyspark.sql.connect.plan import RelationChanges

        rc = RelationChanges("myTable", {"startingVersion": "1"})
        self.assertIn("RelationChanges", rc.print())
        self.assertIn("myTable", rc.print())

    def test_all_the_plans(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        df = df.select(df.col1).filter(df.col2 == 2).sort(df.col3.asc())
        plan = df._plan.to_proto(self.connect)
        self.assertIsNotNone(plan.root, "Root relation must be set")
        self.assertIsNotNone(plan.root.read)

    def test_union(self):
        df1 = self.connect.readTable(table_name=self.tbl_name)
        df2 = self.connect.readTable(table_name=self.tbl_name)
        plan1 = df1.union(df2)._plan.to_proto(self.connect)
        self.assertTrue(plan1.root.set_op.is_all)
        self.assertEqual(proto.SetOperation.SET_OP_TYPE_UNION, plan1.root.set_op.set_op_type)
        plan2 = df1.unionAll(df2)._plan.to_proto(self.connect)
        self.assertTrue(plan2.root.set_op.is_all)
        self.assertEqual(proto.SetOperation.SET_OP_TYPE_UNION, plan2.root.set_op.set_op_type)
        plan3 = df1.unionByName(df2, True)._plan.to_proto(self.connect)
        self.assertTrue(plan3.root.set_op.by_name)
        self.assertEqual(proto.SetOperation.SET_OP_TYPE_UNION, plan3.root.set_op.set_op_type)

    def test_subtract(self):
        # SPARK-41453: test `subtract` API for Python client.
        df1 = self.connect.readTable(table_name=self.tbl_name)
        df2 = self.connect.readTable(table_name=self.tbl_name)
        plan1 = df1.subtract(df2)._plan.to_proto(self.connect)
        self.assertTrue(not plan1.root.set_op.is_all)
        self.assertEqual(proto.SetOperation.SET_OP_TYPE_EXCEPT, plan1.root.set_op.set_op_type)

    def test_except(self):
        # SPARK-41010: test `except` API for Python client.
        df1 = self.connect.readTable(table_name=self.tbl_name)
        df2 = self.connect.readTable(table_name=self.tbl_name)
        plan1 = df1.exceptAll(df2)._plan.to_proto(self.connect)
        self.assertTrue(plan1.root.set_op.is_all)
        self.assertEqual(proto.SetOperation.SET_OP_TYPE_EXCEPT, plan1.root.set_op.set_op_type)

    def test_intersect(self):
        # SPARK-41010: test `intersect` API for Python client.
        df1 = self.connect.readTable(table_name=self.tbl_name)
        df2 = self.connect.readTable(table_name=self.tbl_name)
        plan1 = df1.intersect(df2)._plan.to_proto(self.connect)
        self.assertFalse(plan1.root.set_op.is_all)
        self.assertEqual(proto.SetOperation.SET_OP_TYPE_INTERSECT, plan1.root.set_op.set_op_type)
        plan2 = df1.intersectAll(df2)._plan.to_proto(self.connect)
        self.assertTrue(plan2.root.set_op.is_all)
        self.assertEqual(proto.SetOperation.SET_OP_TYPE_INTERSECT, plan2.root.set_op.set_op_type)

    def test_coalesce_and_repartition(self):
        # SPARK-41026: test Coalesce and Repartition API in Python client.
        df = self.connect.readTable(table_name=self.tbl_name)
        plan1 = df.coalesce(10)._plan.to_proto(self.connect)
        self.assertEqual(10, plan1.root.repartition.num_partitions)
        self.assertFalse(plan1.root.repartition.shuffle)
        plan2 = df.repartition(20)._plan.to_proto(self.connect)
        self.assertTrue(plan2.root.repartition.shuffle)

        with self.assertRaises(PySparkValueError) as pe:
            df.coalesce(-1)._plan.to_proto(self.connect)

        self.check_error(
            exception=pe.exception,
            errorClass="VALUE_NOT_POSITIVE",
            messageParameters={"arg_name": "numPartitions", "arg_value": "-1"},
        )

        with self.assertRaises(PySparkValueError) as pe:
            df.repartition(-1)._plan.to_proto(self.connect)

        self.check_error(
            exception=pe.exception,
            errorClass="VALUE_NOT_POSITIVE",
            messageParameters={"arg_name": "numPartitions", "arg_value": "-1"},
        )

    def test_repartition_by_expression(self):
        # SPARK-41354: test dataframe.repartition(expressions)
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.repartition(10, "col_a", "col_b")._plan.to_proto(self.connect)
        self.assertEqual(10, plan.root.repartition_by_expression.num_partitions)
        self.assertEqual(
            [
                f.unresolved_attribute.unparsed_identifier
                for f in plan.root.repartition_by_expression.partition_exprs
            ],
            ["col_a", "col_b"],
        )

    def test_repartition_by_range(self):
        # SPARK-41354: test dataframe.repartitionByRange(expressions)
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.repartitionByRange(10, "col_a", "col_b")._plan.to_proto(self.connect)
        self.assertEqual(10, plan.root.repartition_by_expression.num_partitions)
        self.assertEqual(
            [
                f.sort_order.child.unresolved_attribute.unparsed_identifier
                for f in plan.root.repartition_by_expression.partition_exprs
            ],
            ["col_a", "col_b"],
        )

    def test_repartition_by_id(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.repartitionById(8, "partition_id")._plan.to_proto(self.connect)
        repartition = plan.root.repartition_by_expression
        self.assertEqual(repartition.num_partitions, 8)
        self.assertEqual(len(repartition.partition_exprs), 1)
        self.assertEqual(
            repartition.partition_exprs[
                0
            ].direct_shuffle_partition_id.child.unresolved_attribute.unparsed_identifier,
            "partition_id",
        )

    def test_to(self):
        # SPARK-41464: test `to` API in Python client.
        df = self.connect.readTable(table_name=self.tbl_name)

        schema = StructType(
            [
                StructField("col1", IntegerType(), True),
                StructField("col2", StringType(), True),
                StructField("map1", MapType(StringType(), IntegerType(), True), True),
                StructField("array1", ArrayType(IntegerType(), True), True),
            ]
        )
        new_plan = df.to(schema)._plan.to_proto(self.connect)
        self.assertEqual(pyspark_types_to_proto_types(schema), new_plan.root.to_schema.schema)

    def test_file_datatype_conversion(self):
        for dt in [
            FileType(),
            FileType.external(),
            ArrayType(FileType.external()),
            MapType(StringType(), FileType()),
            StructType([StructField("f", FileType.external()), StructField("g", FileType())]),
        ]:
            with self.subTest(dt=repr(dt)):
                self.assertEqual(
                    dt, proto_schema_to_pyspark_data_type(pyspark_types_to_proto_types(dt))
                )

        self.assertEqual(
            proto.DataType.FILE_TYPE_MODE_EXTERNAL,
            pyspark_types_to_proto_types(FileType.external()).file.mode,
        )
        self.assertEqual(
            proto.DataType.FILE_TYPE_MODE_UNKNOWN,
            pyspark_types_to_proto_types(FileType()).file.mode,
        )
        # A file without a mode, or with a mode this side does not know, such as the reserved
        # value 2 or a value added later, is an unknown file.
        for file in [
            proto.DataType.File(),
            proto.DataType.File(mode=2),
            proto.DataType.File(mode=42),
        ]:
            with self.subTest(file=str(file)):
                self.assertEqual(
                    FileType(), proto_schema_to_pyspark_data_type(proto.DataType(file=file))
                )

    def test_vector_datatype_conversion(self):
        from pyspark.ml.linalg import VectorUDT

        for element, wire_type in [
            (FloatType(), proto.DataType(float=proto.DataType.Float())),
            (DoubleType(), proto.DataType(double=proto.DataType.Double())),
        ]:
            for dimension in [1, 768, 16384]:
                with self.subTest(element=element, dimension=dimension):
                    vector = VectorDataType(element, dimension)
                    message = proto.DataType(
                        vector=proto.DataType.Vector(element_type=wire_type, dimension=dimension)
                    )
                    self.assertEqual(pyspark_types_to_proto_types(vector), message)
                    self.assertEqual(proto_schema_to_pyspark_data_type(message), vector)

            for nullable in [False, True]:
                with self.subTest(element=element, containsNull=nullable):
                    array = ArrayType(element, nullable)
                    message = proto.DataType(
                        array=proto.DataType.Array(element_type=wire_type, contains_null=nullable)
                    )
                    self.assertEqual(pyspark_types_to_proto_types(array), message)
                    self.assertEqual(proto_schema_to_pyspark_data_type(message), array)

        udt = pyspark_types_to_proto_types(VectorUDT())
        self.assertTrue(udt.HasField("udt"))
        self.assertEqual(proto_schema_to_pyspark_data_type(udt), VectorUDT())

    def test_nested_vector_datatype_conversion(self):
        embedding = VectorDataType(FloatType(), 768)
        point = VectorDataType(DoubleType(), 3)
        for nullable in [False, True]:
            with self.subTest(nullable=nullable):
                nested = StructType([StructField("point", point, nullable)])
                schema = StructType(
                    [
                        StructField("embedding", embedding, not nullable, {"model": "v1"}),
                        StructField("history", ArrayType(nested, not nullable), nullable),
                        StructField("by_id", MapType(IntegerType(), point, nullable), not nullable),
                        StructField("weights", ArrayType(FloatType(), nullable)),
                    ]
                )
                message = pyspark_types_to_proto_types(schema)
                self.assertEqual(proto_schema_to_pyspark_data_type(message), schema)

        mapping = MapType(point, embedding, False)
        message = pyspark_types_to_proto_types(mapping)
        self.assertEqual(message.map.key_type.vector.dimension, 3)
        self.assertEqual(proto_schema_to_pyspark_data_type(message), mapping)

    def test_invalid_vector_datatype_conversion(self):
        element = proto.DataType(float=proto.DataType.Float())
        for dimension in [None, -1, 0, 16385]:
            with self.subTest(dimension=dimension):
                vector = proto.DataType.Vector(element_type=element)
                if dimension is not None:
                    vector.dimension = dimension
                with self.assertRaises(PySparkValueError) as pe:
                    proto_schema_to_pyspark_data_type(proto.DataType(vector=vector))
                self.check_error(
                    pe.exception,
                    "VALUE_NOT_BETWEEN",
                    {"arg_name": "dimension", "min": "1", "max": "16384"},
                )

        vector = proto.DataType.Vector(dimension=3)
        with self.assertRaises(PySparkValueError) as pe:
            proto_schema_to_pyspark_data_type(proto.DataType(vector=vector))
        self.check_error(
            pe.exception,
            "ARGUMENT_REQUIRED",
            {"arg_name": "element_type", "condition": "decoding a VECTOR type"},
        )

        vector.element_type.integer.SetInParent()
        with self.assertRaises(PySparkTypeError) as pe:
            proto_schema_to_pyspark_data_type(proto.DataType(vector=vector))
        self.check_error(
            pe.exception,
            "NOT_EXPECTED_TYPE",
            {
                "arg_name": "elementType",
                "expected_type": "FloatType or DoubleType",
                "arg_type": "IntegerType",
            },
        )

    def test_timestamp_nanos_datatype_conversion(self):
        # SPARK-57462: the nanosecond timestamp types round-trip through the DataType proto.
        for dt in [
            TimestampNTZNanosType(7),
            TimestampNTZNanosType(8),
            TimestampNTZNanosType(9),
            TimestampLTZNanosType(7),
            TimestampLTZNanosType(8),
            TimestampLTZNanosType(9),
        ]:
            with self.subTest(dt=repr(dt)):
                self.assertEqual(
                    dt, proto_schema_to_pyspark_data_type(pyspark_types_to_proto_types(dt))
                )

        schema = StructType(
            [
                StructField("ntz", TimestampNTZNanosType(9), True),
                StructField("arr", ArrayType(TimestampLTZNanosType(7), True), False),
                StructField(
                    "map",
                    MapType(TimestampNTZNanosType(8), TimestampLTZNanosType(9), True),
                    True,
                ),
            ]
        )
        self.assertEqual(
            schema, proto_schema_to_pyspark_data_type(pyspark_types_to_proto_types(schema))
        )

        # `precision` is optional on the wire; types.proto documents 9 as the default.
        self.assertEqual(
            TimestampNTZNanosType(9),
            proto_schema_to_pyspark_data_type(
                proto.DataType(timestamp_ntz_nanos=proto.DataType.TimestampNTZNanos())
            ),
        )
        self.assertEqual(
            TimestampLTZNanosType(9),
            proto_schema_to_pyspark_data_type(
                proto.DataType(timestamp_ltz_nanos=proto.DataType.TimestampLTZNanos())
            ),
        )

    def test_with_columns(self):
        df = self.connect.readTable(table_name=self.tbl_name)

        plan = df.withColumn("constant", lit(1))._plan.to_proto(self.connect)
        alias = plan.root.with_columns.aliases[0]
        self.assertEqual(alias.name, ["constant"])
        self.assertEqual(alias.expr.literal.integer, 1)

        plan = df.withColumns({"constant": lit(1), "copied": df.source})._plan.to_proto(
            self.connect
        )
        aliases = plan.root.with_columns.aliases
        self.assertEqual([alias.name[0] for alias in aliases], ["constant", "copied"])
        self.assertEqual(aliases[0].expr.literal.integer, 1)
        self.assertEqual(
            aliases[1].expr.unresolved_attribute.unparsed_identifier,
            "source",
        )

        plan = df.withMetadata("source", {"origin": "test"})._plan.to_proto(self.connect)
        alias = plan.root.with_columns.aliases[0]
        self.assertEqual(alias.name, ["source"])
        self.assertEqual(alias.metadata, '{"origin": "test"}')

    def test_with_columns_renamed(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.withColumnRenamed("old", "new")._plan.to_proto(self.connect)
        renames = plan.root.with_columns_renamed.renames
        self.assertEqual(
            [(rename.col_name, rename.new_col_name) for rename in renames],
            [("old", "new")],
        )

        plan = df.withColumnsRenamed({"a": "x", "b": "y"})._plan.to_proto(self.connect)
        renames = plan.root.with_columns_renamed.renames
        self.assertEqual(
            [(rename.col_name, rename.new_col_name) for rename in renames],
            [("a", "x"), ("b", "y")],
        )

    def test_with_watermark(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.withWatermark("event_time", "10 minutes")._plan.to_proto(self.connect)
        self.assertEqual(plan.root.with_watermark.event_time, "event_time")
        self.assertEqual(plan.root.with_watermark.delay_threshold, "10 minutes")

    def test_hint(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.hint("REPARTITION", 8, "key")._plan.to_proto(self.connect)
        hint = plan.root.hint
        self.assertEqual(hint.name, "REPARTITION")
        self.assertEqual(hint.parameters[0].literal.integer, 8)
        self.assertEqual(hint.parameters[1].literal.string, "key")

    def test_transpose(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.transpose("key")._plan.to_proto(self.connect)
        self.assertEqual(
            plan.root.transpose.index_columns[0].unresolved_attribute.unparsed_identifier,
            "key",
        )

    def test_to_df(self):
        df = self.connect.readTable(table_name=self.tbl_name)
        plan = df.toDF("first", "second")._plan.to_proto(self.connect)
        self.assertEqual(plan.root.to_df.column_names, ["first", "second"])

    def test_write_operation(self):
        wo = WriteOperation(self.connect.readTable("name")._plan)
        wo.mode = "overwrite"
        wo.source = "parquet"

        p = wo.command(None)
        self.assertIsNotNone(p)
        self.assertFalse(p.write_operation.HasField("path"))
        self.assertFalse(p.write_operation.HasField("table"))

        wo.path = "path"
        p = wo.command(None)
        self.assertIsNotNone(p)
        self.assertTrue(p.write_operation.HasField("path"))
        self.assertFalse(p.write_operation.HasField("table"))

        wo.path = None
        wo.table_name = "table"
        wo.table_save_method = "save_as_table"
        p = wo.command(None)
        self.assertFalse(p.write_operation.HasField("path"))
        self.assertTrue(p.write_operation.HasField("table"))

        wo.bucket_cols = ["a", "b", "c"]
        p = wo.command(None)
        self.assertFalse(p.write_operation.HasField("bucket_by"))

        wo.num_buckets = 10
        p = wo.command(None)
        self.assertTrue(p.write_operation.HasField("bucket_by"))

        # Unsupported save mode
        wo.mode = "unknown"
        with self.assertRaises(ValueError):
            wo.command(None)

    def test_column_regexp(self):
        # SPARK-41438: test colRegex
        df = self.connect.readTable(table_name=self.tbl_name)
        col = df.colRegex("col_name")
        self.assertIsInstance(col, Column)
        self.assertEqual("Column<'UnresolvedRegex(col_name)'>", str(col))

        col_plan = col.to_plan(None)
        self.assertIsNotNone(col_plan)
        self.assertEqual(col_plan.unresolved_regex.col_name, "col_name")

    def test_print(self):
        # SPARK-41717: test print
        self.assertEqual(
            self.connect.sql("SELECT 1")._plan.print().strip(),
            "<SQL query='SELECT 1', args='None', named_args='None', views='None'>",
        )
        self.assertEqual(
            self.connect.range(1, 10)._plan.print().strip(),
            "<Range start='1', end='10', step='1', num_partitions='None'>",
        )

    def test_repr(self):
        # SPARK-41717: test __repr_html__
        self.assertIn("query: SELECT 1", self.connect.sql("SELECT 1")._plan._repr_html_().strip())

        expected = (
            "<b>Range</b><br/>",
            "start: 1 <br/>",
            "end: 10 <br/>",
            "step: 1 <br/>",
            "num_partitions: None <br/>",
        )
        actual = self.connect.range(1, 10)._plan._repr_html_().strip()
        for line in expected:
            self.assertIn(line, actual)

    def test_select_with_columns_and_strings(self):
        df = self.connect.with_plan(Read("table"))
        self.assertIsNotNone(df.select(col("name"))._plan.to_proto(self.connect))
        self.assertIsNotNone(df.select("name"))
        self.assertIsNotNone(df.select("name", "name2"))
        self.assertIsNotNone(df.select(col("name"), col("name2")))
        self.assertIsNotNone(df.select(col("name"), "name2"))
        self.assertIsNotNone(df.select("*"))

    def test_join_with_join_type(self):
        df_left = self.connect.with_plan(Read("table"))
        df_right = self.connect.with_plan(Read("table"))
        for join_type_str, join_type in [
            (None, proto.Join.JoinType.JOIN_TYPE_INNER),
            ("inner", proto.Join.JoinType.JOIN_TYPE_INNER),
            ("outer", proto.Join.JoinType.JOIN_TYPE_FULL_OUTER),
            ("full", proto.Join.JoinType.JOIN_TYPE_FULL_OUTER),
            ("fullouter", proto.Join.JoinType.JOIN_TYPE_FULL_OUTER),
            ("full_outer", proto.Join.JoinType.JOIN_TYPE_FULL_OUTER),
            ("left", proto.Join.JoinType.JOIN_TYPE_LEFT_OUTER),
            ("leftouter", proto.Join.JoinType.JOIN_TYPE_LEFT_OUTER),
            ("left_outer", proto.Join.JoinType.JOIN_TYPE_LEFT_OUTER),
            ("right", proto.Join.JoinType.JOIN_TYPE_RIGHT_OUTER),
            ("rightouter", proto.Join.JoinType.JOIN_TYPE_RIGHT_OUTER),
            ("right_outer", proto.Join.JoinType.JOIN_TYPE_RIGHT_OUTER),
            ("semi", proto.Join.JoinType.JOIN_TYPE_LEFT_SEMI),
            ("leftsemi", proto.Join.JoinType.JOIN_TYPE_LEFT_SEMI),
            ("left_semi", proto.Join.JoinType.JOIN_TYPE_LEFT_SEMI),
            ("anti", proto.Join.JoinType.JOIN_TYPE_LEFT_ANTI),
            ("leftanti", proto.Join.JoinType.JOIN_TYPE_LEFT_ANTI),
            ("left_anti", proto.Join.JoinType.JOIN_TYPE_LEFT_ANTI),
            ("cross", proto.Join.JoinType.JOIN_TYPE_CROSS),
        ]:
            joined_df = df_left.join(df_right, on=col("name"), how=join_type_str)._plan.to_proto(
                self.connect
            )
            self.assertEqual(joined_df.root.join.join_type, join_type)

    def test_simple_column_expressions(self):
        df = self.connect.with_plan(Read("table"))

        c1 = df.col_name
        self.assertIsInstance(c1, Column)
        c2 = df["col_name"]
        self.assertIsInstance(c2, Column)
        c3 = col("col_name")
        self.assertIsInstance(c3, Column)

        # All Protos should be identical
        cp1 = c1.to_plan(None)
        cp2 = c2.to_plan(None)
        cp3 = c3.to_plan(None)

        self.assertIsNotNone(cp1)
        self.assertEqual(cp1, cp2)
        self.assertEqual(
            cp2.unresolved_attribute.unparsed_identifier,
            cp3.unresolved_attribute.unparsed_identifier,
        )
        self.assertTrue(cp2.unresolved_attribute.HasField("plan_id"))
        self.assertFalse(cp3.unresolved_attribute.HasField("plan_id"))

    def test_null_literal(self):
        null_lit = lit(None)
        null_lit_p = null_lit.to_plan(None)
        self.assertEqual(null_lit_p.literal.HasField("null"), True)

    def test_binary_literal(self):
        val = b"binary\0\0asas"
        bin_lit = lit(val)
        bin_lit_p = bin_lit.to_plan(None)
        self.assertEqual(bin_lit_p.literal.binary, val)

    def test_uuid_literal(self):
        val = uuid.uuid4()
        with self.assertRaises(TypeError):
            lit(val)

    def test_column_literals(self):
        df = self.connect.with_plan(Read("table"))
        lit_df = df.select(lit(10))
        self.assertIsNotNone(lit_df._plan.to_proto(self.connect))

        self.assertIsNotNone(lit(10).to_plan(None))
        plan = lit(10).to_plan(None)
        self.assertIs(plan.literal.integer, 10)

        plan = lit(1 << 33).to_plan(None)
        self.assertEqual(plan.literal.long, 1 << 33)

    def test_numeric_literal_types(self):
        int_lit = lit(10)
        float_lit = lit(10.1)
        decimal_lit = lit(decimal.Decimal(99))

        self.assertIsNotNone(int_lit.to_plan(None))
        self.assertIsNotNone(float_lit.to_plan(None))
        self.assertIsNotNone(decimal_lit.to_plan(None))

    def test_float_nan_inf(self):
        na_lit = lit(float("nan"))
        self.assertIsNotNone(na_lit.to_plan(None))

        inf_lit = lit(float("inf"))
        self.assertIsNotNone(inf_lit.to_plan(None))

        inf_lit = lit(float("-inf"))
        self.assertIsNotNone(inf_lit.to_plan(None))

    def test_datetime_literal_types(self):
        """Test the different timestamp, date, time, and timedelta types."""
        datetime_lit = lit(datetime.datetime.now())

        p = datetime_lit.to_plan(None)
        self.assertIsNotNone(datetime_lit.to_plan(None))
        self.assertGreater(p.literal.timestamp, 10000000000000)

        date_lit = lit(datetime.date.today())
        time_delta = lit(datetime.timedelta(days=1, seconds=2, microseconds=3))

        self.assertIsNotNone(date_lit.to_plan(None))
        self.assertIsNotNone(time_delta.to_plan(None))
        # (24 * 3600 + 2) * 1000000 + 3
        self.assertEqual(86402000003, time_delta.to_plan(None).literal.day_time_interval)

        time_lit = lit(datetime.time(23, 59, 59, 999999))
        self.assertIsNotNone(time_lit.to_plan(None))
        self.assertEqual(time_lit.to_plan(None).literal.time.nano, 86399999999000)

    def test_list_to_literal(self):
        """Test conversion of lists to literals"""
        empty_list = []
        single_type = [1, 2, 3, 4]
        multi_type = ["ooo", 1, "asas", 2.3]

        empty_list_lit = lit(empty_list)
        single_type_lit = lit(single_type)
        multi_type_lit = lit(multi_type)

        p = empty_list_lit.to_plan(None)
        self.assertIsNotNone(p)

        p = single_type_lit.to_plan(None)
        self.assertIsNotNone(p)

        p = multi_type_lit.to_plan(None)
        self.assertIsNotNone(p)

    def test_column_alias(self) -> None:
        # SPARK-40809: Support for Column Aliases
        col0 = col("a").alias("martin")
        self.assertEqual("Column<'a AS martin'>", str(col0))

        col0 = col("a").alias("martin", metadata={"pii": True})
        plan = col0.to_plan(None)
        self.assertIsNotNone(plan)
        self.assertEqual(plan.alias.metadata, '{"pii": true}')

    def test_column_expressions(self):
        """Test a more complex combination of expressions and their translation into
        the protobuf structure."""
        df = self.connect.with_plan(Read("table"))

        expr = lit(10) < lit(10)
        expr_plan = expr.to_plan(None)
        self.assertIsNotNone(expr_plan.unresolved_function)
        self.assertEqual(expr_plan.unresolved_function.function_name, "<")

        expr = df.id % lit(10) == lit(10)
        expr_plan = expr.to_plan(None)
        self.assertIsNotNone(expr_plan.unresolved_function)
        self.assertEqual(expr_plan.unresolved_function.function_name, "==")

        lit_fun = expr_plan.unresolved_function.arguments[1]
        self.assertIsInstance(lit_fun, proto.Expression)
        self.assertIsInstance(lit_fun.literal, proto.Expression.Literal)
        self.assertEqual(lit_fun.literal.integer, 10)

        mod_fun = expr_plan.unresolved_function.arguments[0]
        self.assertIsInstance(mod_fun, proto.Expression)
        self.assertIsInstance(mod_fun.unresolved_function, proto.Expression.UnresolvedFunction)
        self.assertEqual(len(mod_fun.unresolved_function.arguments), 2)
        self.assertIsInstance(mod_fun.unresolved_function.arguments[0], proto.Expression)
        self.assertIsInstance(
            mod_fun.unresolved_function.arguments[0].unresolved_attribute,
            proto.Expression.UnresolvedAttribute,
        )
        self.assertEqual(
            mod_fun.unresolved_function.arguments[0].unresolved_attribute.unparsed_identifier, "id"
        )

    def test_literal_expression_with_arrays(self):
        l0 = LiteralExpression._from_value(["x", "y", "z"]).to_plan(None).literal
        self.assertTrue(l0.array.element_type.HasField("string"))
        self.assertEqual(len(l0.array.elements), 3)
        self.assertEqual(l0.array.elements[0].string, "x")
        self.assertEqual(l0.array.elements[1].string, "y")
        self.assertEqual(l0.array.elements[2].string, "z")

        l1 = LiteralExpression._from_value([3, -3]).to_plan(None).literal
        self.assertTrue(l1.array.element_type.HasField("integer"))
        self.assertEqual(len(l1.array.elements), 2)
        self.assertEqual(l1.array.elements[0].integer, 3)
        self.assertEqual(l1.array.elements[1].integer, -3)

        l2 = LiteralExpression._from_value([float("nan"), -3.0, 0.0]).to_plan(None).literal
        self.assertTrue(l2.array.element_type.HasField("double"))
        self.assertEqual(len(l2.array.elements), 3)
        self.assertTrue(math.isnan(l2.array.elements[0].double))
        self.assertEqual(l2.array.elements[1].double, -3.0)
        self.assertEqual(l2.array.elements[2].double, 0.0)

        l3 = LiteralExpression._from_value([[3, 4], [5, 6, 7]]).to_plan(None).literal
        self.assertTrue(l3.array.element_type.HasField("array"))
        self.assertTrue(l3.array.element_type.array.element_type.HasField("integer"))
        self.assertEqual(len(l3.array.elements), 2)
        self.assertEqual(len(l3.array.elements[0].array.elements), 2)
        self.assertEqual(len(l3.array.elements[1].array.elements), 3)

        l4 = (
            LiteralExpression._from_value([[float("inf"), 0.4], [0.5, float("nan")], []])
            .to_plan(None)
            .literal
        )
        self.assertTrue(l4.array.element_type.HasField("array"))
        self.assertTrue(l4.array.element_type.array.element_type.HasField("double"))
        self.assertEqual(len(l4.array.elements), 3)
        self.assertEqual(len(l4.array.elements[0].array.elements), 2)
        self.assertEqual(len(l4.array.elements[1].array.elements), 2)
        self.assertEqual(len(l4.array.elements[2].array.elements), 0)

    def test_literal_to_any_conversion(self):
        for value in [
            b"binary\0\0asas",
            True,
            False,
            0,
            12,
            -1,
            0.0,
            1.234567,
            decimal.Decimal(0.0),
            decimal.Decimal(1.234567),
            "sss",
            datetime.date(2022, 12, 13),
            datetime.time(12, 13, 14),
            datetime.datetime.now(),
            datetime.timedelta(1, 2, 3),
            [1, 2, 3, 4, 5, 6],
            [-1.0, 2.0, 3.0],
            ["x", "y", "z"],
            [[1.0, 2.0, 3.0], [4.0, 5.0], [6.0]],
        ]:
            lit = LiteralExpression._from_value(value)
            proto_lit = lit.to_plan(None).literal
            value2 = LiteralExpression._to_value(proto_lit)
            self.assertEqual(value, value2)

        with self.assertRaises(AssertionError):
            lit = LiteralExpression._from_value(1.234567)
            proto_lit = lit.to_plan(None).literal
            LiteralExpression._to_value(proto_lit, StringType())

        with self.assertRaises(AssertionError):
            lit = LiteralExpression._from_value("1.234567")
            proto_lit = lit.to_plan(None).literal
            LiteralExpression._to_value(proto_lit, DoubleType())

        with self.assertRaises(AssertionError):
            # build a array<string> proto literal, but with incorrect elements
            proto_lit = proto.Expression().literal
            proto_lit.array.element_type.CopyFrom(pyspark_types_to_proto_types(StringType()))
            proto_lit.array.elements.append(
                LiteralExpression("string", StringType()).to_plan(None).literal
            )
            proto_lit.array.elements.append(
                LiteralExpression(1.234, DoubleType()).to_plan(None).literal
            )

            LiteralExpression._to_value(proto_lit, DoubleType)


if should_test_connect:

    class _StubPlan(LogicalPlan):
        """Minimal LogicalPlan that returns a fixed observations dict."""

        def __init__(self, observations=None):
            super().__init__(None)
            self._obs = observations or {}

        @property
        def observations(self):
            return self._obs

        def plan(self, session):
            raise NotImplementedError

        def print(self, indent=0):
            return ""


@unittest.skipIf(not should_test_connect, connect_requirement_message)
class TestObservationMerging(unittest.TestCase):
    """Verify that observations are deduplicated when plan branches share the same key."""

    def test_join_with_duplicate_observation_names(self):
        obs = MagicMock()
        obs._name = "shared"
        shared = {"shared": obs}

        left = _StubPlan(observations=shared)
        right = _StubPlan(observations=shared)

        join = Join.__new__(Join)
        join._child = left
        join.right = right

        result = join.observations
        self.assertEqual(result, {"shared": obs})

    def test_join_with_distinct_observations(self):
        obs_a = MagicMock()
        obs_a._name = "a"
        obs_b = MagicMock()
        obs_b._name = "b"

        left = _StubPlan(observations={"a": obs_a})
        right = _StubPlan(observations={"b": obs_b})

        join = Join.__new__(Join)
        join._child = left
        join.right = right

        result = join.observations
        self.assertEqual(result, {"a": obs_a, "b": obs_b})

    def test_set_operation_with_duplicate_observation_names(self):
        obs = MagicMock()
        obs._name = "shared"
        shared = {"shared": obs}

        left = _StubPlan(observations=shared)
        right = _StubPlan(observations=shared)

        set_op = SetOperation.__new__(SetOperation)
        set_op._child = left
        set_op.other = right

        result = set_op.observations
        self.assertEqual(result, {"shared": obs})

    def test_collect_metrics_with_duplicate_observation_name(self):
        obs = Observation("my_metric")
        parent = _StubPlan(observations={"my_metric": obs})

        cm = CollectMetrics.__new__(CollectMetrics)
        cm._child = parent
        cm._observation = obs
        cm._exprs = []

        result = cm.observations
        self.assertEqual(result, {"my_metric": obs})


if __name__ == "__main__":
    from pyspark.testing import main

    main()
