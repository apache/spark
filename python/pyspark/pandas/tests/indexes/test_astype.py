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


import numpy as np
import pandas as pd

import pyspark.pandas as ps
from pyspark.testing.pandasutils import PandasOnSparkTestCase, TestUtils


class IndexesAsTypeMixin:
    def test_astype(self):
        pidx = pd.Index([10, 20, 15, 30, 45], name="x")
        psidx = ps.Index(pidx)

        self.assert_eq(psidx.astype(int), pidx.astype(int))
        self.assert_eq(psidx.astype(np.int8), pidx.astype(np.int8))
        self.assert_eq(psidx.astype(np.int16), pidx.astype(np.int16))
        self.assert_eq(psidx.astype(np.int32), pidx.astype(np.int32))
        self.assert_eq(psidx.astype(np.int64), pidx.astype(np.int64))
        self.assert_eq(psidx.astype(np.byte), pidx.astype(np.byte))
        self.assert_eq(psidx.astype("int"), pidx.astype("int"))
        self.assert_eq(psidx.astype("int8"), pidx.astype("int8"))
        self.assert_eq(psidx.astype("int16"), pidx.astype("int16"))
        self.assert_eq(psidx.astype("int32"), pidx.astype("int32"))
        self.assert_eq(psidx.astype("int64"), pidx.astype("int64"))
        self.assert_eq(psidx.astype("b"), pidx.astype("b"))
        self.assert_eq(psidx.astype("byte"), pidx.astype("byte"))
        self.assert_eq(psidx.astype("i"), pidx.astype("i"))
        self.assert_eq(psidx.astype("long"), pidx.astype("long"))
        self.assert_eq(psidx.astype("short"), pidx.astype("short"))
        self.assert_eq(psidx.astype(np.float32), pidx.astype(np.float32))
        self.assert_eq(psidx.astype(np.float64), pidx.astype(np.float64))
        self.assert_eq(psidx.astype("float"), pidx.astype("float"))
        self.assert_eq(psidx.astype("float32"), pidx.astype("float32"))
        self.assert_eq(psidx.astype("float64"), pidx.astype("float64"))
        self.assert_eq(psidx.astype("double"), pidx.astype("double"))
        self.assert_eq(psidx.astype("f"), pidx.astype("f"))
        self.assert_eq(psidx.astype(bool), pidx.astype(bool))
        self.assert_eq(psidx.astype("bool"), pidx.astype("bool"))
        self.assert_eq(psidx.astype("?"), pidx.astype("?"))
        self.assert_eq(psidx.astype(np.str_), pidx.astype(np.str_))
        self.assert_eq(psidx.astype("str"), pidx.astype("str"))
        self.assert_eq(psidx.astype("U"), pidx.astype("U"))

        pidx = pd.Index([10, 20, 15, 30, 45, None], name="x")
        psidx = ps.Index(pidx)
        self.assert_eq(psidx.astype(bool), pidx.astype(bool))
        self.assert_eq(psidx.astype(str), pidx.astype(str))

        pidx = pd.Index(["hi", "hi ", " ", " \t", "", None], name="x")
        psidx = ps.Index(pidx)

        self.assert_eq(psidx.astype(bool), pidx.astype(bool))
        self.assert_eq(psidx.astype(str), pidx.astype(str))

        pidx = pd.Index([True, False, None], name="x")
        psidx = ps.Index(pidx)

        self.assert_eq(psidx.astype(bool), pidx.astype(bool))

        pidx = pd.Index(["2020-10-27"], name="x")
        psidx = ps.Index(pidx)

        self.assert_eq(psidx.astype("datetime64[ns]"), pidx.astype("datetime64[ns]"))

        with self.assertRaisesRegex(TypeError, "not understood"):
            psidx.astype("int63")

    def test_astype_object(self):
        for pidx in [
            pd.DatetimeIndex(["2020-01-01", "2020-01-02", None], name="x"),
            pd.TimedeltaIndex(["1 day", "2 days", None], name="x"),
        ]:
            psidx = ps.from_pandas(pidx)
            for dtype in [object, "object", "O", np.object_, np.dtype("O")]:
                self.assert_eq(psidx.astype(dtype), pidx.astype(dtype))
                self.assertEqual(psidx.astype(dtype).dtype, np.dtype("O"))

            # The cast only changes the dtype, so values stay usable afterwards.
            self.assertEqual(
                psidx.astype(object).isnull().to_numpy().tolist(),
                pidx.astype(object).isnull().tolist(),
            )

        pser = pd.Series(pd.to_datetime(["2020-01-01", None]), name="x")
        self.assert_eq(ps.from_pandas(pser).astype(object), pser.astype(object))
        pser = pd.Series(pd.to_timedelta(["1 day", None]), name="x")
        self.assert_eq(ps.from_pandas(pser).astype(object), pser.astype(object))

    def test_astype_object_edge_cases(self):
        # Empty and all-null indexes.
        for pidx in [
            pd.DatetimeIndex([], name="x"),
            pd.TimedeltaIndex([], name="x"),
            pd.DatetimeIndex([None, None], name="x"),
            pd.TimedeltaIndex([None, None], name="x"),
        ]:
            psidx = ps.from_pandas(pidx)
            self.assert_eq(psidx.astype(object), pidx.astype(object))
            self.assertEqual(psidx.astype(object).dtype, np.dtype("O"))

        # The original index is not changed.
        psidx = ps.from_pandas(pd.DatetimeIndex(["2020-01-01"]))
        psidx.astype(object)
        self.assertEqual(psidx.dtype, np.dtype("datetime64[ns]"))

        # Series, including empty and all-null ones, keeps its (datetime) index.
        for pser in [
            pd.Series(pd.to_datetime(["2020-01-01", None, "2020-01-03"]), name="x"),
            pd.Series(pd.to_timedelta(["1 day", None, "3 days"]), name="x"),
            pd.Series(pd.to_datetime([]), name="x"),
            pd.Series(pd.to_timedelta([]), name="x"),
            pd.Series(pd.to_datetime([None, None]), name="x"),
            pd.Series(pd.to_timedelta([None, None]), name="x"),
            pd.Series(
                pd.to_datetime(["2020-01-01", None]),
                index=pd.DatetimeIndex(["2021-01-01", "2021-01-02"], name="i"),
                name="x",
            ),
        ]:
            psser = ps.from_pandas(pser)
            self.assert_eq(psser.astype(object), pser.astype(object))
            self.assertEqual(psser.astype(object).dtype, np.dtype("O"))
            self.assert_eq(psser.astype(object).index, pser.index)

        # Values are still usable after the cast.
        pidx = pd.DatetimeIndex(["2020-01-01", None], name="x")
        psidx = ps.from_pandas(pidx)
        self.assert_eq(psidx.astype(object).isnull().to_numpy(), pidx.isnull())

    def test_object_column_of_datetime_like_as_index(self):
        # An object column of timestamps or timedeltas still becomes a DatetimeIndex or
        # TimedeltaIndex, as in pandas; only `astype(object)` gives an object Index.
        for values, index_type, dtype in [
            ([pd.Timestamp("2020-01-01"), pd.Timestamp("2020-01-02")], "DatetimeIndex", "<M8[ns]"),
            ([pd.Timedelta("1 day"), pd.Timedelta("2 days")], "TimedeltaIndex", "<m8[ns]"),
        ]:
            pdf = pd.DataFrame({"a": pd.Series(values, dtype=object), "b": [1, 2]})
            pidx = pdf.set_index("a").index
            self.assertEqual((type(pidx).__name__, pidx.dtype), (index_type, np.dtype(dtype)))

            psdfs = {
                "set_index": ps.from_pandas(pdf).set_index("a"),
                "drop=False": ps.from_pandas(pdf).set_index("a", drop=False),
                "reset_index": ps.from_pandas(pdf).set_index("a").reset_index().set_index("a"),
                "pandas set_index": ps.from_pandas(pdf.set_index("a")),
            }
            for name, psdf in psdfs.items():
                with self.subTest(index_type=index_type, case=name):
                    for result in [psdf.to_pandas().index, psdf.index.to_pandas()]:
                        self.assertEqual(type(result).__name__, index_type)
                        self.assertEqual(result.dtype, np.dtype(dtype))
                    self.assertEqual(type(psdf.index).__name__, index_type)
                    self.assertEqual(psdf.index.dtype, np.dtype(dtype))
                    self.assert_eq(psdf.index, pidx)

            # The column kept by `drop=False` is a datetime64 or timedelta64 column.
            self.assertEqual(psdfs["drop=False"]["a"].to_pandas().dtype, np.dtype(dtype))

            # Only an explicit `astype(object)` gives an object Index.
            for psidx in [psdfs["set_index"].index, psdfs["pandas set_index"].index]:
                result = psidx.astype(object)
                self.assertEqual(result.dtype, np.dtype("O"))
                self.assertEqual(result.to_pandas().dtype, np.dtype("O"))
                self.assertEqual(type(result.to_pandas()), pd.Index)
                self.assert_eq(result, pidx.astype(object))

    def test_multi_index_astype(self):
        pmidx = pd.MultiIndex.from_tuples([(1, "a"), (2, "b"), (3, None)], names=["x", "y"])
        psmidx = ps.from_pandas(pmidx)

        for dtype in [object, "object", "O", np.object_, np.dtype("O")]:
            self.assert_eq(psmidx.astype(dtype), pmidx.astype(dtype))
        self.assertIsNot(psmidx.astype(object), psmidx)

        for dtype in [int, str, "int64", "datetime64[ns]"]:
            with self.assertRaisesRegex(TypeError, "anything other than object"):
                psmidx.astype(dtype)
            with self.assertRaisesRegex(TypeError, "anything other than object"):
                pmidx.astype(dtype)


class IndexesAsTypeTests(
    IndexesAsTypeMixin,
    PandasOnSparkTestCase,
    TestUtils,
):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
