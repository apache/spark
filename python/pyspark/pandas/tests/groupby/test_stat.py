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
from decimal import Decimal
from typing import Optional, Type

import numpy as np
import pandas as pd

from pyspark import pandas as ps
from pyspark.loose_version import LooseVersion
from pyspark.testing.pandasutils import PandasOnSparkTestCase

using_pandas3 = LooseVersion(pd.__version__) >= "3.0.0"


class GroupbyStatTestingFuncMixin:
    # TODO: All statistical functions should leverage this utility
    def _test_stat_func(
        self, func, check_exact=True, expected_error: Optional[Type[Exception]] = None
    ):
        pdf, psdf = self.pdf, self.psdf
        for p_groupby_obj, ps_groupby_obj in [
            # Against DataFrameGroupBy
            (pdf.groupby("A"), psdf.groupby("A")),
            # Against DataFrameGroupBy with an aggregation column of string type
            (pdf.groupby("A")[["C"]], psdf.groupby("A")[["C"]]),
            # Against SeriesGroupBy
            (pdf.groupby("A")["B"], psdf.groupby("A")["B"]),
        ]:
            if expected_error is None:
                self.assert_eq(
                    func(p_groupby_obj).sort_index(),
                    func(ps_groupby_obj).sort_index(),
                    check_exact=check_exact,
                )
            else:
                with self.assertRaises(expected_error):
                    func(p_groupby_obj)
                with self.assertRaises(expected_error):
                    func(ps_groupby_obj)


class GroupbyStatMixin(GroupbyStatTestingFuncMixin):
    @property
    def pdf(self):
        return pd.DataFrame(
            {
                "A": [1, 2, 1, 2],
                "B": [3.1, 4.1, 4.1, 3.1],
                "C": ["a", "b", "b", "a"],
                "D": [True, False, False, True],
            }
        )

    @property
    def psdf(self):
        return ps.from_pandas(self.pdf)

    def test_mean(self):
        self._test_stat_func(lambda groupby_obj: groupby_obj.mean(numeric_only=True))
        if LooseVersion(pd.__version__) >= "3.0.0":
            # pandas < 3 raises an error when numeric_only is False or None
            self._test_stat_func(
                lambda groupby_obj: groupby_obj.mean(numeric_only=None),
                expected_error=ValueError if using_pandas3 else None,
            )
        psdf = self.psdf
        with self.assertRaises(TypeError):
            psdf.groupby("A")["C"].mean()

    def test_min(self):
        self._test_stat_func(lambda groupby_obj: groupby_obj.min())
        self._test_stat_func(lambda groupby_obj: groupby_obj.min(min_count=2))
        self._test_stat_func(
            lambda groupby_obj: groupby_obj.min(numeric_only=None),
            expected_error=ValueError if using_pandas3 else None,
        )
        self._test_stat_func(lambda groupby_obj: groupby_obj.min(numeric_only=True))
        self._test_stat_func(lambda groupby_obj: groupby_obj.min(numeric_only=True, min_count=2))

    def test_max(self):
        self._test_stat_func(lambda groupby_obj: groupby_obj.max())
        self._test_stat_func(lambda groupby_obj: groupby_obj.max(min_count=2))
        self._test_stat_func(
            lambda groupby_obj: groupby_obj.max(numeric_only=None),
            expected_error=ValueError if using_pandas3 else None,
        )
        self._test_stat_func(lambda groupby_obj: groupby_obj.max(numeric_only=True))
        self._test_stat_func(lambda groupby_obj: groupby_obj.max(numeric_only=True, min_count=2))

    def test_sum(self):
        pdf = pd.DataFrame(
            {
                "A": ["a", "a", "b", "a"],
                "B": [1, 2, 1, 2],
                "C": [-1.5, np.nan, -3.2, 0.1],
            }
        )
        psdf = ps.from_pandas(pdf)
        self.assert_eq(pdf.groupby("A").sum().sort_index(), psdf.groupby("A").sum().sort_index())
        self.assert_eq(
            pdf.groupby("A").sum(min_count=2).sort_index(),
            psdf.groupby("A").sum(min_count=2).sort_index(),
        )
        self.assert_eq(
            pdf.groupby("A").sum(min_count=3).sort_index(),
            psdf.groupby("A").sum(min_count=3).sort_index(),
        )
        self._test_stat_func(
            lambda groupby_obj: groupby_obj.sum(numeric_only=None),
            expected_error=ValueError if using_pandas3 else None,
        )

    def test_sum_missing_group_key(self):
        # SPARK-63256: the missing key can itself be the column being summed.
        pdf = pd.DataFrame({"A": [np.nan]})
        psdf = ps.from_pandas(pdf)
        self.assert_eq(
            psdf.groupby("A", dropna=False)["A"].sum(),
            pdf.groupby("A", dropna=False)["A"].sum(),
        )

    def test_sum_all_missing(self):
        pdf = pd.DataFrame(
            {
                "A": [1, 1, 2, 2, np.nan],
                "B": [np.nan, np.nan, 4.0, np.nan, np.nan],
                "C": [1, 2, 3, 4, 5],
            }
        )
        psdf = ps.from_pandas(pdf)
        for dropna in [True, False]:
            pgb = pdf.groupby("A", dropna=dropna)
            psgb = psdf.groupby("A", dropna=dropna)
            for min_count in [-1, 0, 1, 2]:
                with self.subTest(dropna=dropna, min_count=min_count):
                    self.assert_eq(
                        psgb.sum(min_count=min_count).sort_index(),
                        pgb.sum(min_count=min_count).sort_index(),
                    )
                    self.assert_eq(
                        psgb["B"].sum(min_count=min_count).sort_index(),
                        pgb["B"].sum(min_count=min_count).sort_index(),
                    )

    def test_sum_decimal_overflow(self):
        # A non-ANSI sum can also be null when the group has non-null values.
        with self.sql_conf({"spark.sql.ansi.enabled": False}):
            psdf = self.spark.createDataFrame(
                [(1, None), (2, Decimal(9)), (2, Decimal(1))], "A int, B decimal(38, 37)"
            ).pandas_api()
            result = psdf.groupby("A")["B"].sum()
            self.assertEqual(result.spark.data_type, psdf["B"].spark.data_type)
            self.assertEqual(result.to_pandas().to_dict(), {1: Decimal(0), 2: None})


class GroupbyStatTests(
    GroupbyStatMixin,
    PandasOnSparkTestCase,
):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
