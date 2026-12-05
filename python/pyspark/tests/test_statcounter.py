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
import json
import math
import unittest

from pyspark.statcounter import StatCounter
from pyspark.testing.utils import (
    ReusedPySparkTestCase,
    have_pandas,
    pandas_requirement_message,
)


class StatCounterTests(ReusedPySparkTestCase):
    def test_base(self):
        stats = self.sc.parallelize([1.0, 2.0, 3.0, 4.0]).stats()
        self.assertEqual(stats.count(), 4)
        self.assertEqual(stats.max(), 4.0)
        self.assertEqual(stats.mean(), 2.5)
        self.assertEqual(stats.min(), 1.0)
        self.assertAlmostEqual(stats.stdev(), 1.118033988749895)
        self.assertAlmostEqual(stats.sampleStdev(), 1.2909944487358056)
        self.assertEqual(stats.sum(), 10.0)
        self.assertAlmostEqual(stats.variance(), 1.25)
        self.assertAlmostEqual(stats.sampleVariance(), 1.6666666666666667)

    def test_as_dict(self):
        stats = self.sc.parallelize([1.0, 2.0, 3.0, 4.0]).stats().asDict()
        self.assertEqual(stats["count"], 4)
        self.assertEqual(stats["max"], 4.0)
        self.assertEqual(stats["mean"], 2.5)
        self.assertEqual(stats["min"], 1.0)
        self.assertAlmostEqual(stats["stdev"], 1.2909944487358056)
        self.assertEqual(stats["sum"], 10.0)
        self.assertAlmostEqual(stats["variance"], 1.6666666666666667)

        stats = self.sc.parallelize([1.0, 2.0, 3.0, 4.0]).stats().asDict(sample=True)
        self.assertEqual(stats["count"], 4)
        self.assertEqual(stats["max"], 4.0)
        self.assertEqual(stats["mean"], 2.5)
        self.assertEqual(stats["min"], 1.0)
        self.assertAlmostEqual(stats["stdev"], 1.118033988749895)
        self.assertEqual(stats["sum"], 10.0)
        self.assertAlmostEqual(stats["variance"], 1.25)

    def test_merge(self):
        stats = StatCounter([1.0, 2.0, 3.0, 4.0])
        stats.merge(5.0)
        self.assertEqual(stats.count(), 5)
        self.assertEqual(stats.max(), 5.0)
        self.assertEqual(stats.mean(), 3.0)
        self.assertEqual(stats.min(), 1.0)
        self.assertAlmostEqual(stats.stdev(), 1.414213562373095)
        self.assertAlmostEqual(stats.sampleStdev(), 1.5811388300841898)
        self.assertEqual(stats.sum(), 15.0)
        self.assertAlmostEqual(stats.variance(), 2.0)
        self.assertAlmostEqual(stats.sampleVariance(), 2.5)

    def test_merge_stats(self):
        stats1 = StatCounter([1.0, 2.0, 3.0, 4.0])
        stats2 = StatCounter([1.0, 2.0, 3.0, 4.0])
        stats = stats1.mergeStats(stats2)
        self.assertEqual(stats.count(), 8)
        self.assertEqual(stats.max(), 4.0)
        self.assertEqual(stats.mean(), 2.5)
        self.assertEqual(stats.min(), 1.0)
        self.assertAlmostEqual(stats.stdev(), 1.118033988749895)
        self.assertAlmostEqual(stats.sampleStdev(), 1.1952286093343936)
        self.assertEqual(stats.sum(), 20.0)
        self.assertAlmostEqual(stats.variance(), 1.25)
        self.assertAlmostEqual(stats.sampleVariance(), 1.4285714285714286)
        execution_statements = [
            StatCounter([1.0, 2.0]).mergeStats(StatCounter(range(1, 301))),
            StatCounter(range(1, 301)).mergeStats(StatCounter([1.0, 2.0])),
        ]
        for stats in execution_statements:
            self.assertEqual(stats.count(), 302)
            self.assertEqual(stats.max(), 300.0)
            self.assertEqual(stats.min(), 1.0)
            self.assertAlmostEqual(stats.mean(), 149.51324503311)
            self.assertAlmostEqual(stats.variance(), 7596.302804701549)
            self.assertAlmostEqual(stats.sampleVariance(), 7621.539691095905)

    def test_variance_when_size_zero(self):
        # SPARK-38854: Test case to improve test coverage when
        # StatCounter argument is empty list or None
        arguments = [[], None]

        for arg in arguments:
            stats = StatCounter(arg)
            self.assertTrue(math.isnan(stats.variance()))
            self.assertTrue(math.isnan(stats.sampleVariance()))
            self.assertEqual(stats.count(), 0)
            self.assertTrue(math.isinf(stats.max()))
            self.assertTrue(math.isinf(stats.min()))
            self.assertEqual(stats.mean(), 0.0)

    def test_merge_stats_with_self(self):
        stats = StatCounter([1.0, 2.0, 3.0, 4.0])
        stats.mergeStats(stats)
        self.assertEqual(stats.count(), 8)
        self.assertEqual(stats.max(), 4.0)
        self.assertEqual(stats.mean(), 2.5)
        self.assertEqual(stats.min(), 1.0)
        self.assertAlmostEqual(stats.stdev(), 1.118033988749895)
        self.assertAlmostEqual(stats.sampleStdev(), 1.1952286093343936)
        self.assertEqual(stats.sum(), 20.0)
        self.assertAlmostEqual(stats.variance(), 1.25)
        self.assertAlmostEqual(stats.sampleVariance(), 1.4285714285714286)

    # ----------------------------------------------------------------------------------
    # Tests for the honors project improvements in pyspark/statcounter.py.
    # Each test names the "[Honors improvement N]" it covers.
    # ----------------------------------------------------------------------------------

    # [Honors improvement 1] popVariance() / popStdev() match Scala and the existing
    # population methods, both for an RDD's stats and for an empty StatCounter.
    def test_pop_variance_and_stdev(self):
        stats = self.sc.parallelize([1.0, 2.0, 3.0, 4.0]).stats()
        self.assertAlmostEqual(stats.popVariance(), 1.25)
        self.assertAlmostEqual(stats.popStdev(), 1.118033988749895)
        self.assertEqual(stats.popVariance(), stats.variance())
        self.assertEqual(stats.popStdev(), stats.stdev())

        empty = StatCounter()
        self.assertTrue(math.isnan(empty.popVariance()))
        self.assertTrue(math.isnan(empty.popStdev()))

    # [Honors improvement 2] range() is max - min, and NaN (not -inf) when empty.
    def test_range(self):
        stats = self.sc.parallelize([4.0, -1.0, 2.5]).stats()
        self.assertEqual(stats.range(), 5.0)
        self.assertEqual(StatCounter([7.0]).range(), 0.0)
        self.assertTrue(math.isnan(StatCounter().range()))

    # [Honors improvements 3 and 4] summary() prints every row of _summaryRows()
    # as an aligned table.
    def test_summary(self):
        stats = self.sc.parallelize([1.0, 2.0, 3.0, 4.0]).stats()
        expected = "\n".join(
            [
                "count                    4",
                "mean                2.5000",
                "sum                10.0000",
                "min                 1.0000",
                "max                 4.0000",
                "range               3.0000",
                "variance            1.2500",
                "sampleVariance      1.6667",
                "stdev               1.1180",
                "sampleStdev         1.2910",
            ]
        )
        self.assertEqual(stats.summary(), expected)

    # [Honors improvement 4] summary() must not crash on an empty StatCounter, and
    # shows nan/inf for the statistics that have no value yet.
    def test_summary_empty(self):
        lines = StatCounter().summary().split("\n")
        self.assertEqual(len(lines), 10)
        self.assertEqual(lines[0], "count                    0")
        self.assertTrue(lines[5].startswith("range") and lines[5].endswith("nan"))

    # [Honors improvement 5] _repr_html_() renders one table row per statistic.
    def test_repr_html(self):
        html = StatCounter([1.0, 2.0, 3.0, 4.0])._repr_html_()
        self.assertTrue(html.startswith("<table>") and html.endswith("</table>"))
        # One header row plus one row for each of the 10 statistics.
        self.assertEqual(html.count("<tr>"), 11)
        self.assertIn("<tr><th>range</th><td>3.0000</td></tr>", html)

    # [Honors improvement 6] toJSON() round-trips through json.loads with full precision.
    def test_to_json(self):
        stats = self.sc.parallelize([1.0, 2.0, 3.0, 4.0]).stats()
        result = json.loads(stats.toJSON())
        self.assertEqual(result["count"], 4)
        self.assertEqual(result["range"], 3.0)
        self.assertAlmostEqual(result["sampleStdev"], 1.2909944487358056)
        # 10 statistics plus the "state" section used by fromJSON() (improvement 8).
        self.assertEqual(len(result), 11)
        self.assertEqual(
            result["state"],
            {
                "n": 4,
                "mu": 2.5,
                "m2": 5.0,
                "m3": 0.0,  # [Honors improvement 12] symmetric data: no skew
                "m4": 10.25,  # [Honors improvement 12] 2 * (1.5**4 + 0.5**4)
                "minValue": 1.0,
                "maxValue": 4.0,
            },
        )

    # [Honors improvement 6] NaN and infinity become null, so the output is strict JSON.
    def test_to_json_empty_is_valid_json(self):
        text = StatCounter().toJSON()
        self.assertNotIn("NaN", text)
        self.assertNotIn("Infinity", text)
        # parse_constant is only called for NaN/Infinity; fail the test if it ever is.
        result = json.loads(text, parse_constant=lambda c: self.fail("invalid JSON: " + c))
        self.assertIsNone(result["variance"])
        self.assertIsNone(result["min"])
        self.assertEqual(result["count"], 0)

    # [Honors improvement 7] toPandas() returns a float Series indexed by name.
    @unittest.skipIf(not have_pandas, pandas_requirement_message)
    def test_to_pandas(self):
        series = self.sc.parallelize([1.0, 2.0, 3.0, 4.0]).stats().toPandas()
        self.assertEqual(series.name, "stats")
        self.assertEqual(str(series.dtype), "float64")
        self.assertEqual(series["count"], 4.0)
        self.assertEqual(series["range"], 3.0)
        self.assertAlmostEqual(series["stdev"], 1.118033988749895)

    # [Honors improvement 9] standardError() is sampleStdev / sqrt(n), and NaN when there
    # are fewer than two values (sampleStdev is undefined there).
    def test_standard_error(self):
        data = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
        stats = self.sc.parallelize(data).stats()
        self.assertAlmostEqual(stats.standardError(), stats.sampleStdev() / math.sqrt(8))
        self.assertAlmostEqual(stats.standardError(), 0.7559289460184544)
        self.assertTrue(math.isnan(StatCounter([3.0]).standardError()))
        self.assertTrue(math.isnan(StatCounter().standardError()))

    # [Honors improvement 9] coefficientOfVariation() is the population stdev divided by
    # the mean, is the same for data in different units, and is NaN for a zero mean.
    def test_coefficient_of_variation(self):
        data = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]  # mean 5, population stdev 2
        stats = self.sc.parallelize(data).stats()
        self.assertAlmostEqual(stats.coefficientOfVariation(), 0.4)
        # Scaling the data (e.g. meters -> centimeters) does not change it.
        scaled = StatCounter([x * 100 for x in data])
        self.assertAlmostEqual(scaled.coefficientOfVariation(), 0.4)
        # A negative mean gives a negative coefficient of variation.
        self.assertAlmostEqual(StatCounter([-x for x in data]).coefficientOfVariation(), -0.4)
        self.assertTrue(math.isnan(StatCounter([-1.0, 1.0]).coefficientOfVariation()))
        self.assertTrue(math.isnan(StatCounter().coefficientOfVariation()))

    # [Honors improvement 10] zScore() measures distance from the mean in population
    # standard deviations, and is NaN when there is nothing to measure against.
    def test_z_score(self):
        data = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]  # mean 5, population stdev 2
        stats = self.sc.parallelize(data).stats()
        self.assertEqual(stats.zScore(5.0), 0.0)
        self.assertAlmostEqual(stats.zScore(9.0), 2.0)
        self.assertAlmostEqual(stats.zScore(3.0), -1.0)
        # Values that were never counted can be scored too.
        self.assertAlmostEqual(stats.zScore(12.0), 3.5)
        for x in [-3.0, 0.5, 100.0]:
            self.assertAlmostEqual(stats.zScore(x), (x - stats.mean()) / stats.stdev())

        # All values equal: stdev is 0, so there is no scale. Must not be +/-inf.
        self.assertTrue(math.isnan(StatCounter([5.0, 5.0, 5.0]).zScore(6.0)))
        self.assertTrue(math.isnan(StatCounter([5.0]).zScore(5.0)))
        self.assertTrue(math.isnan(StatCounter().zScore(1.0)))

    # [Honors improvement 11] "a + b" gives the same statistics as counting all of the
    # values together, and does not change either input (unlike mergeStats()).
    def test_add(self):
        left_values = [1.0, 2.0, 3.5, 8.0]
        right_values = [10.0, -4.0, 6.25]
        left = StatCounter(left_values)
        right = StatCounter(right_values)
        left_before = left.summary()
        right_before = right.summary()

        total = left + right
        expected = self.sc.parallelize(left_values + right_values).stats()
        self.assertIsNot(total, left)
        self.assertIsNot(total, right)
        self.assertEqual(total.count(), expected.count())
        self.assertAlmostEqual(total.mean(), expected.mean())
        self.assertAlmostEqual(total.variance(), expected.variance())
        self.assertEqual(total.min(), expected.min())
        self.assertEqual(total.max(), expected.max())

        # The inputs are unchanged.
        self.assertEqual(left.summary(), left_before)
        self.assertEqual(right.summary(), right_before)

        # Adding an empty StatCounter, or a StatCounter to itself, also works.
        self.assertEqual((left + StatCounter()).summary(), left_before)
        self.assertEqual((StatCounter() + left).summary(), left_before)
        doubled = left + left
        self.assertEqual(doubled.count(), 8)
        self.assertEqual(left.count(), 4)

    # [Honors improvement 11] Python's built-in sum() combines a list of StatCounters,
    # including an empty list, and the start value 0 is not counted as a value.
    def test_sum_builtin(self):
        parts = [[1.0, 2.0], [3.0], [4.0, 5.0, 6.0]]
        counters = [StatCounter(p) for p in parts]
        total = sum(counters)
        self.assertIsInstance(total, StatCounter)
        self.assertEqual(total.count(), 6)
        self.assertAlmostEqual(total.mean(), 3.5)
        self.assertEqual(total.min(), 1.0)
        # sum() did not change the first counter, even though it was added to first.
        self.assertEqual(counters[0].count(), 2)

        # sum() of no StatCounters is the int 0, as for any sum(); with an explicit
        # start value it is an empty StatCounter.
        self.assertEqual(sum([]), 0)
        self.assertEqual(sum([], StatCounter()).count(), 0)

    # [Honors improvement 11] Only StatCounters can be added; anything else is a TypeError.
    def test_add_rejects_other_types(self):
        stats = StatCounter([1.0, 2.0])
        for other in [5.0, 1, True, "text", [1.0], None]:
            with self.assertRaises(TypeError, msg=repr(other)):
                stats + other
            with self.assertRaises(TypeError, msg=repr(other)):
                other + stats
        self.assertEqual(stats.count(), 2)

    # [Honors improvement 12] Reference skewness and kurtosis, computed the slow, obvious
    # way (two passes, straight from the definition), to check StatCounter against.
    @staticmethod
    def _shape(values):
        n = len(values)
        mean = sum(values) / n
        m2 = sum((x - mean) ** 2 for x in values)
        m3 = sum((x - mean) ** 3 for x in values)
        m4 = sum((x - mean) ** 4 for x in values)
        return math.sqrt(n) * m3 / m2**1.5, n * m4 / (m2 * m2) - 3

    # [Honors improvement 12] merge() one value at a time matches the definition, for
    # symmetric, right-skewed and left-skewed data.
    def test_skewness_and_kurtosis(self):
        datasets = [
            [1.0, 2.0, 3.0, 4.0],  # symmetric: skewness 0
            [1.0, 1.0, 1.0, 5.0],  # one large value: positive skew
            [-5.0, 1.0, 1.0, 1.0],  # one small value: negative skew
            [2.5, -1.0, 7.0, 3.25, 100.0, 0.5, 4.0, 4.0, -20.0],
            [1e6 + x for x in [1.0, 2.0, 4.0, 8.0, 16.0]],  # large offset, small spread
        ]
        for data in datasets:
            stats = self.sc.parallelize(data).stats()
            skewness, kurtosis = self._shape(data)
            self.assertAlmostEqual(stats.skewness(), skewness, places=6, msg=data)
            self.assertAlmostEqual(stats.kurtosis(), kurtosis, places=6, msg=data)

        self.assertAlmostEqual(StatCounter([1.0, 2.0, 3.0, 4.0]).skewness(), 0.0)
        self.assertAlmostEqual(StatCounter([1.0, 2.0, 3.0, 4.0]).kurtosis(), -1.36)
        self.assertGreater(StatCounter([1.0, 1.0, 1.0, 5.0]).skewness(), 0)
        self.assertLess(StatCounter([-5.0, 1.0, 1.0, 1.0]).skewness(), 0)

    # [Honors improvement 12] No spread means no shape: NaN, never a division error.
    def test_skewness_and_kurtosis_undefined(self):
        for data in [[], [3.0], [3.0, 3.0, 3.0]]:
            stats = StatCounter(data)
            self.assertTrue(math.isnan(stats.skewness()), data)
            self.assertTrue(math.isnan(stats.kurtosis()), data)

    # [Honors improvement 12] mergeStats() combines m3 and m4 exactly, however the data
    # is split. The splits include the uneven cases (one side over 10x the other), which
    # take different branches when mergeStats() updates the mean.
    def test_skewness_and_kurtosis_merge_stats(self):
        data = [2.5, -1.0, 7.0, 3.25, 100.0, 0.5, 4.0, 4.0, -20.0, 13.0, 6.0, 1.5]
        data = data * 2  # 24 values, so a split of 1 vs 23 is uneven
        skewness, kurtosis = self._shape(data)
        for split in [0, 1, 2, 5, 12, 19, 22, 23, 24]:
            left = StatCounter(data[:split])
            right = StatCounter(data[split:])
            merged = left.mergeStats(right)
            self.assertAlmostEqual(merged.skewness(), skewness, places=6, msg=split)
            self.assertAlmostEqual(merged.kurtosis(), kurtosis, places=6, msg=split)

        # Many small pieces, as with an RDD of many partitions.
        pieces = [StatCounter(data[i : i + 3]) for i in range(0, len(data), 3)]
        total = sum(pieces)
        self.assertAlmostEqual(total.skewness(), skewness, places=6)
        self.assertAlmostEqual(total.kurtosis(), kurtosis, places=6)

        # Merging with itself counts every value twice, which does not change the shape.
        once = StatCounter(data)
        once.mergeStats(once)
        self.assertAlmostEqual(once.skewness(), skewness, places=6)
        self.assertAlmostEqual(once.kurtosis(), kurtosis, places=6)

    # [Honors improvement 12] fromJSON() rejects saved state without m3 and m4, since
    # skewness() and kurtosis() could not be computed from it.
    def test_from_json_requires_higher_moments(self):
        state = '{"state": {"n": 4, "mu": 2.5, "m2": 5.0, "minValue": 1.0, "maxValue": 4.0}}'
        with self.assertRaisesRegex(ValueError, "missing m3, m4"):
            StatCounter.fromJSON(state)

    # Helper for the fromJSON() tests: the seven internal numbers of a StatCounter.
    @staticmethod
    def _state(stats):
        return (stats.n, stats.mu, stats.m2, stats.m3, stats.m4, stats.minValue, stats.maxValue)

    # [Honors improvement 8] toJSON() -> fromJSON() gives back exactly the same
    # StatCounter: every internal number and every statistic match, with nothing rounded.
    def test_from_json_round_trip(self):
        original = self.sc.parallelize([1.5, -2.0, 3.25, 10.0, 0.1]).stats()
        restored = StatCounter.fromJSON(original.toJSON())
        self.assertIsInstance(restored, StatCounter)
        self.assertEqual(self._state(restored), self._state(original))
        self.assertEqual(restored.summary(), original.summary())
        # Saving the restored copy again produces the same JSON.
        self.assertEqual(restored.toJSON(), original.toJSON())

    # [Honors improvement 8] The main use case: merge saved stats with new stats and
    # get the same answer as computing stats over all of the data at once.
    def test_from_json_then_merge_matches_full_data(self):
        day1 = [1.0, 2.0, 3.5, 8.0]
        day2 = [10.0, -4.0, 6.25]
        saved_day1 = self.sc.parallelize(day1).stats().toJSON()
        day2_stats = self.sc.parallelize(day2).stats()

        combined = StatCounter.fromJSON(saved_day1).mergeStats(day2_stats)
        everything = self.sc.parallelize(day1 + day2).stats()

        self.assertEqual(combined.count(), everything.count())
        self.assertAlmostEqual(combined.mean(), everything.mean())
        self.assertAlmostEqual(combined.variance(), everything.variance())
        self.assertAlmostEqual(combined.sampleStdev(), everything.sampleStdev())
        self.assertEqual(combined.min(), everything.min())
        self.assertEqual(combined.max(), everything.max())
        # [Honors improvement 12] The shape statistics survive saving and merging too.
        self.assertAlmostEqual(combined.skewness(), everything.skewness())
        self.assertAlmostEqual(combined.kurtosis(), everything.kurtosis())

    # [Honors improvement 8] An empty StatCounter (min = +inf, max = -inf) survives the
    # round trip, keeps strict JSON, and still works when values are added afterwards.
    def test_from_json_empty(self):
        text = StatCounter().toJSON()
        state = json.loads(text, parse_constant=lambda c: self.fail("invalid JSON: " + c))["state"]
        self.assertEqual(state["minValue"], "inf")
        self.assertEqual(state["maxValue"], "-inf")

        restored = StatCounter.fromJSON(text)
        self.assertEqual(restored.count(), 0)
        self.assertEqual(restored.min(), float("inf"))
        self.assertEqual(restored.max(), float("-inf"))

        restored.merge(5.0)
        self.assertEqual(restored.count(), 1)
        self.assertEqual(restored.min(), 5.0)
        self.assertEqual(restored.max(), 5.0)

    # [Honors improvement 8] Input that did not come from toJSON() gets a clear
    # ValueError instead of a confusing KeyError or a half-built StatCounter.
    def test_from_json_rejects_bad_input(self):
        bad_inputs = [
            "not json at all",
            "[1, 2, 3]",
            '{"count": 4, "mean": 2.5}',  # stats without the "state" section
            '{"state": {"n": 4, "mu": 2.5}}',  # "state" with fields missing
        ]
        for text in bad_inputs:
            with self.assertRaises(ValueError, msg=text):
                StatCounter.fromJSON(text)


if __name__ == "__main__":
    from pyspark.testing import main

    main()
