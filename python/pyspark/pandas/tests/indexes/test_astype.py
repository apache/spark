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
from pyspark.loose_version import LooseVersion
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
            for dtype in [object, "object", "O", "object_", np.object_, np.dtype("O")]:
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
        pidx = pd.DatetimeIndex(["2020-01-01"])
        psidx = ps.from_pandas(pidx)
        psidx.astype(object)
        self.assertEqual(psidx.dtype, pidx.dtype)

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

    def test_object_column_of_datetime_like(self):
        # An object column of timestamps or timedeltas from pandas keeps its existing behavior:
        # the object dtype on the pandas-on-Spark side, and the dtype pandas infers in
        # to_pandas(). Only an explicit `astype(object)` changes what to_pandas() returns.
        # pandas 3 does not infer the dtype of an object column, so it stays object there.
        is_pandas_3 = LooseVersion(pd.__version__) >= LooseVersion("3.0.0")
        for values, index_type in [
            ([pd.Timestamp("2020-01-01"), pd.Timestamp("2020-01-02")], "DatetimeIndex"),
            ([pd.Timedelta("1 day"), pd.Timedelta("2 days")], "TimedeltaIndex"),
        ]:
            obj = np.dtype("O")
            # The dtype pandas infers, e.g. datetime64[ns] before pandas 3 and datetime64[us] in 3.
            inferred = pd.Series(values).dtype
            dtype = obj if is_pandas_3 else inferred
            pandas_index_type = "Index" if is_pandas_3 else index_type
            pdf = pd.DataFrame({"t": pd.Series(values, dtype=object), "b": [1, 2]})
            psdf = ps.from_pandas(pdf)

            with self.subTest(index_type=index_type):
                self.assertEqual(psdf.dtypes["t"], obj)
                self.assertEqual(list(psdf.select_dtypes(include=object).columns), ["t"])
                self.assertEqual(psdf.to_pandas().dtypes["t"], dtype)
                self.assertEqual(psdf["t"].to_pandas().dtype, dtype)

                psdfs = {
                    "set_index": psdf.set_index("t"),
                    "drop=False": psdf.set_index("t", drop=False),
                    "reset_index": psdf.set_index("t").reset_index().set_index("t"),
                }
                for name, result in psdfs.items():
                    self.assertEqual(type(result.index).__name__, index_type, name)
                    self.assertEqual(result.index.dtype, obj, name)
                    for pidx in [result.to_pandas().index, result.index.to_pandas()]:
                        self.assertEqual(type(pidx).__name__, pandas_index_type, name)
                        self.assertEqual(pidx.dtype, dtype, name)
                self.assertEqual(psdfs["drop=False"]["t"].dtype, obj)
                self.assertEqual(psdfs["drop=False"]["t"].to_pandas().dtype, dtype)
                self.assertEqual(psdfs["drop=False"].to_pandas()["t"].dtype, dtype)

                result = ps.from_pandas(pdf.set_index("t"))
                # from_pandas infers the dtype of an object index with any pandas version.
                self.assertEqual(result.index.dtype, inferred)
                self.assertEqual(type(result.to_pandas().index).__name__, index_type)

                # Only an explicit `astype(object)` gives an object Index.
                result = psdf.set_index("t").index.astype(object)
                self.assertEqual(result.dtype, obj)
                self.assertEqual(type(result.to_pandas()), pd.Index)
                self.assertEqual(result.to_pandas().dtype, obj)

    def test_astype_object_with_set_index_and_to_series(self):
        # pandas infers the dtype again when values move between the columns and the index.
        for values in [
            [pd.Timestamp("2020-01-01"), None],
            [pd.Timedelta("1 day"), None],
        ]:
            pdf = pd.DataFrame({"a": values, "b": [1, 2]}).astype({"a": object})
            psdf = ps.from_pandas(pd.DataFrame({"a": values, "b": [1, 2]})).astype({"a": object})
            with self.subTest(dtype=pdf.dtypes["a"]):
                self.assert_eq(psdf, pdf)
                self.assert_eq(psdf.set_index("a"), pdf.set_index("a"))
                self.assert_eq(psdf.set_index("a", drop=False), pdf.set_index("a", drop=False))
                self.assert_eq(psdf.set_index(["a", "b"]), pdf.set_index(["a", "b"]))
                self.assert_eq(psdf.set_index("b", append=True), pdf.set_index("b", append=True))

                pidx = pd.Index(values, name="x").astype(object)
                psidx = ps.from_pandas(pd.Index(values, name="x")).astype(object)
                self.assert_eq(psidx.to_series(), pidx.to_series())
                self.assert_eq(psidx.to_series().index, pidx.to_series().index)
                self.assert_eq(psidx.to_frame(), pidx.to_frame())
                self.assert_eq(
                    psidx.to_frame().reset_index(drop=True), pidx.to_frame().reset_index(drop=True)
                )
                self.assert_eq(
                    psidx.to_series(name="y").reset_index(),
                    pidx.to_series(name="y").reset_index(),
                )
                self.assert_eq(
                    psidx.to_frame(index=False).set_index("x"),
                    pidx.to_frame(index=False).set_index("x"),
                )

                # pandas builds the levels from the object values, so the level dtype depends on
                # the pandas version, e.g. datetime64 in pandas 2.2 and object since pandas 2.3.
                pres = pidx.to_frame(name="a").assign(b=1).set_index("b", append=True)
                psres = psidx.to_frame(name="a").assign(b=1).set_index("b", append=True)
                self.assert_eq(
                    psres.to_pandas().index.get_level_values(0), pres.index.get_level_values(0)
                )
                self.assertEqual(
                    psres.to_pandas().index.levels[0].dtype, pres.index.levels[0].dtype
                )

        # pandas infers the dtype from the values again, e.g. datetime64 for values that are all
        # NaT, even from a TimedeltaIndex.
        for pidx in [
            pd.DatetimeIndex([None, None], name="x"),
            pd.TimedeltaIndex([None, None], name="x"),
            pd.DatetimeIndex(["2020-01-01", None], name="x"),
            pd.TimedeltaIndex(["1 day", None], name="x"),
        ]:
            psidx = ps.from_pandas(pidx)
            with self.subTest(pidx=pidx):
                self.assert_eq(psidx.astype(object).to_series(), pidx.astype(object).to_series())
                self.assertEqual(
                    psidx.astype(object).to_series().to_pandas().dtype,
                    pidx.astype(object).to_series().dtype,
                )

    def test_multi_index_astype(self):
        pmidx = pd.MultiIndex.from_tuples([(1, "a"), (2, "b"), (3, None)], names=["x", "y"])
        psmidx = ps.from_pandas(pmidx)

        for dtype in [object, "object", "O", "object_", np.object_, np.dtype("O")]:
            self.assert_eq(psmidx.astype(dtype), pmidx.astype(dtype))
        self.assertIsNot(psmidx.astype(object), psmidx)

        for dtype in [int, str, "int64", "datetime64[ns]"]:
            with self.assertRaisesRegex(TypeError, "anything other than object"):
                psmidx.astype(dtype)
            with self.assertRaisesRegex(TypeError, "anything other than object"):
                pmidx.astype(dtype)

        for dtype in ["category", pd.CategoricalDtype()]:
            with self.assertRaisesRegex(NotImplementedError, "Categorical are not supported"):
                psmidx.astype(dtype)
            with self.assertRaisesRegex(NotImplementedError, "Categorical are not supported"):
                pmidx.astype(dtype)

        with self.assertRaisesRegex(TypeError, "not understood"):
            psmidx.astype("int63")


class IndexesAsTypeTests(
    IndexesAsTypeMixin,
    PandasOnSparkTestCase,
    TestUtils,
):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
