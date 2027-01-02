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

# This file is ported from spark/util/StatCounter.scala

# ======================================================================================
# HONORS PROJECT IMPROVEMENTS (Alex Ryan, CS544)
#
# StatCounter is the object returned by ``rdd.stats()``. Before these changes, the only
# ways to see its results were a one-line repr like
#     (count: 4, mean: 2.5, stdev: 1.118033988749895, max: 4.0, min: 1.0)
# or ``asDict()``. The improvements below make the statistics easier to read, easier to
# export, and bring the Python API in line with the Scala StatCounter it was ported from.
#
# Every improvement is marked in the code below with a "[Honors improvement N]" header
# comment explaining what was missing before and what the change improves:
#
#   1    popVariance(), popStdev()  - Scala has had these since Spark 2.1.0; Python never
#                                     got them. They name the "divide by N" statistics
#                                     explicitly, instead of the ambiguous variance()/stdev().
#   2    range()                    - max - min in one call; returns NaN for empty data
#                                     instead of the misleading -inf.
#   3    _summaryRows()             - one private list of (name, value) pairs that every
#                                     output method below is built from, so they always agree.
#   4    summary()                  - a readable, aligned text table for print().
#   5    _repr_html_()              - Jupyter notebooks show rdd.stats() as an HTML table.
#   6    toJSON()                   - export the statistics as strict, valid JSON, including
#                                     the exact internal state needed by fromJSON().
#   7    toPandas()                 - export the statistics as a pandas Series for plotting
#                                     or further analysis.
#   8    fromJSON()                 - rebuild a working StatCounter from saved JSON, so saved
#                                     stats (e.g. yesterday's) can be merged with new ones
#                                     without re-reading the original data.
#   9    standardError(),           - how precise the mean is, and how spread out the data
#        coefficientOfVariation()     is relative to its mean (a unit-free comparison).
#   10   zScore(value)              - how many standard deviations a value is from the mean,
#                                     for spotting outliers in new data.
#   11   __add__(), __radd__()      - combine StatCounters with "a + b" or sum([...]) without
#                                     changing either input (mergeStats() changes its caller).
#   12   skewness(), kurtosis()     - the shape of the data (lopsided? heavy tails?), kept
#                                     exact through merge() and mergeStats() by tracking two
#                                     more running sums, m3 and m4.
# ======================================================================================

import copy
import json  # [Honors improvements 6 and 8] used by toJSON() and fromJSON()
import math
from typing import TYPE_CHECKING, Any, Callable, Dict, Iterable, List, Optional, Tuple, Union

if TYPE_CHECKING:
    # [Honors improvement 7] only imported for type hints; pandas stays an optional
    # dependency because toPandas() imports it lazily at call time.
    import pandas as pd


class StatCounter:
    def __init__(self, values: Optional[Iterable[float]] = None):
        maximum: Callable[[float, float], float]
        minimum: Callable[[float, float], float]
        sqrt: Callable[[float], float]
        try:
            from numpy import maximum, minimum, sqrt
        except ImportError:
            maximum = max
            minimum = min
            sqrt = math.sqrt

        self.maximum = maximum
        self.minimum = minimum
        self.sqrt = sqrt
        if values is None:
            values = list()
        self.n = 0  # Running count of our values
        self.mu = 0.0  # Running mean of our values
        self.m2 = 0.0  # Running variance numerator (sum of (x - mean)^2)
        # [Honors improvement 12] the same idea one and two powers higher, for skewness()
        # and kurtosis().
        self.m3 = 0.0  # Running sum of (x - mean)^3
        self.m4 = 0.0  # Running sum of (x - mean)^4
        self.maxValue = float("-inf")
        self.minValue = float("inf")

        for v in values:
            self.merge(v)

    # Add a value into this StatCounter, updating the internal statistics.
    def merge(self, value: float) -> "StatCounter":
        delta = value - self.mu
        self.n += 1
        self.mu += delta / self.n

        # [Honors improvement 12] Update m4 and m3 (Terriberry's one-pass formulas). They
        # must be updated before m2 and m4 before m3, because each one uses the OLD
        # value of the lower moments.
        n = self.n
        delta_n = delta / n
        delta_n2 = delta_n * delta_n
        term1 = delta * delta_n * (n - 1)  # the amount m2 grows by, below
        self.m4 += (
            term1 * delta_n2 * (n * n - 3 * n + 3) + 6 * delta_n2 * self.m2 - 4 * delta_n * self.m3
        )
        self.m3 += term1 * delta_n * (n - 2) - 3 * delta_n * self.m2

        self.m2 += delta * (value - self.mu)
        self.maxValue = self.maximum(self.maxValue, value)
        self.minValue = self.minimum(self.minValue, value)

        return self

    # Merge another StatCounter into this one, adding up the internal statistics.
    def mergeStats(self, other: "StatCounter") -> "StatCounter":
        if not isinstance(other, StatCounter):
            raise TypeError("Can only merge StatCounter but got %s" % type(other))

        if other is self:  # reference equality holds
            self.mergeStats(other.copy())  # Avoid overwriting fields in a weird order
        else:
            if self.n == 0:
                self.mu = other.mu
                self.m2 = other.m2
                self.m3 = other.m3
                self.m4 = other.m4
                self.n = other.n
                self.maxValue = other.maxValue
                self.minValue = other.minValue

            elif other.n != 0:
                delta = other.mu - self.mu
                if other.n * 10 < self.n:
                    self.mu = self.mu + (delta * other.n) / (self.n + other.n)
                elif self.n * 10 < other.n:
                    self.mu = other.mu - (delta * self.n) / (self.n + other.n)
                else:
                    self.mu = (self.mu * self.n + other.mu * other.n) / (self.n + other.n)

                self.maxValue = self.maximum(self.maxValue, other.maxValue)
                self.minValue = self.minimum(self.minValue, other.minValue)

                # [Honors improvement 12] Combine m4 and m3 (Pebay's pairwise formulas, the
                # higher-moment versions of the m2 line below). Like in merge(), m4 goes
                # first, then m3, then m2, so each uses the OLD values of the lower moments.
                n_a, n_b = self.n, other.n
                n_ab = n_a + n_b
                delta2 = delta * delta
                self.m4 += (
                    other.m4
                    + delta2 * delta2 * n_a * n_b * (n_a * n_a - n_a * n_b + n_b * n_b) / n_ab**3
                    + 6 * delta2 * (n_a * n_a * other.m2 + n_b * n_b * self.m2) / n_ab**2
                    + 4 * delta * (n_a * other.m3 - n_b * self.m3) / n_ab
                )
                self.m3 += (
                    other.m3
                    + delta2 * delta * n_a * n_b * (n_a - n_b) / n_ab**2
                    + 3 * delta * (n_a * other.m2 - n_b * self.m2) / n_ab
                )

                self.m2 += other.m2 + (delta * delta * self.n * other.n) / (self.n + other.n)
                self.n += other.n
        return self

    # Clone this StatCounter
    def copy(self) -> "StatCounter":
        return copy.deepcopy(self)

    # ----------------------------------------------------------------------------------
    # [Honors improvement 11] __add__() and __radd__()
    # Before: the only way to combine two StatCounters was a.mergeStats(b), which
    #         CHANGES a. Code like "total = monday.mergeStats(tuesday)" silently also
    #         rewrites monday, a common source of bugs when monday is used again later.
    #         Combining a list of them needed a manual loop.
    # After:  "a + b" returns a NEW StatCounter and leaves both a and b unchanged, and
    #         Python's built-in sum() works on a list of StatCounters, e.g.
    #             weekly = sum(daily_stats)
    #             weekly = sum(StatCounter.fromJSON(t) for t in saved_json)  # improvement 8
    # Design choice: only StatCounters can be added. "stats + 5.0" could mean "add the
    #         value 5.0" or "shift every value by 5.0", so it is rejected (TypeError)
    #         rather than guessing; use merge(5.0) to add a value.
    # ----------------------------------------------------------------------------------
    def __add__(self, other: object) -> "StatCounter":
        """
        Return a new StatCounter combining this one and ``other``.

        Neither StatCounter is changed. The result is the same as computing the
        statistics over the values of both.

        .. versionadded:: 5.0.0

        Examples
        --------
        >>> a = StatCounter([1.0, 2.0])
        >>> b = StatCounter([3.0, 4.0])
        >>> (a + b).mean()
        2.5
        >>> a.count()
        2
        """
        if not isinstance(other, StatCounter):
            # Returning NotImplemented (instead of raising) lets Python try the other
            # operand's __radd__ first, then raise its standard TypeError.
            return NotImplemented
        return self.copy().mergeStats(other)

    def __radd__(self, other: object) -> "StatCounter":
        """
        Support ``sum()`` over StatCounters.

        ``sum()`` starts from the integer 0, so it first computes ``0 + stats``; that
        is treated as adding an empty StatCounter.

        .. versionadded:: 5.0.0

        Examples
        --------
        >>> sum([StatCounter([1.0]), StatCounter([2.0]), StatCounter([6.0])]).mean()
        3.0
        """
        # isinstance(other, int) alone would also accept True/False (bool is an int).
        if type(other) is int and other == 0:
            return self.copy()
        # StatCounter + StatCounter is always handled by __add__, so anything else here
        # is an unsupported type.
        return NotImplemented

    def count(self) -> int:
        return int(self.n)

    def mean(self) -> float:
        return self.mu

    def sum(self) -> float:
        return self.n * self.mu

    def min(self) -> float:
        return self.minValue

    def max(self) -> float:
        return self.maxValue

    # Return the variance of the values.
    def variance(self) -> float:
        if self.n == 0:
            return float("nan")
        else:
            return self.m2 / self.n

    #
    # Return the sample variance, which corrects for bias in estimating the variance by dividing
    # by N-1 instead of N.
    #
    def sampleVariance(self) -> float:
        if self.n <= 1:
            return float("nan")
        else:
            return self.m2 / (self.n - 1)

    # Return the standard deviation of the values.
    def stdev(self) -> float:
        return self.sqrt(self.variance())

    #
    # Return the sample standard deviation of the values, which corrects for bias in estimating the
    # variance by dividing by N-1 instead of N.
    #
    def sampleStdev(self) -> float:
        return self.sqrt(self.sampleVariance())

    def asDict(self, sample: bool = False) -> Dict[str, float]:
        """Returns the :class:`StatCounter` members as a ``dict``.

        Examples
        --------
        >>> sc.parallelize([1., 2., 3., 4.]).stats().asDict()
        {'count': 4L,
         'max': 4.0,
         'mean': 2.5,
         'min': 1.0,
         'stdev': 1.2909944487358056,
         'sum': 10.0,
         'variance': 1.6666666666666667}
        """
        return {
            "count": self.count(),
            "mean": self.mean(),
            "sum": self.sum(),
            "min": self.min(),
            "max": self.max(),
            "stdev": self.stdev() if sample else self.sampleStdev(),
            "variance": self.variance() if sample else self.sampleVariance(),
        }

    def __repr__(self) -> str:
        return "(count: %s, mean: %s, stdev: %s, max: %s, min: %s)" % (
            self.count(),
            self.mean(),
            self.stdev(),
            self.max(),
            self.min(),
        )

    # ----------------------------------------------------------------------------------
    # [Honors improvement 1] popVariance() and popStdev()
    # Before: the Scala StatCounter (core/.../util/StatCounter.scala) gained popVariance
    #         and popStdev in Spark 2.1.0, but this Python port never got them. Code that
    #         works on rdd.stats() in Scala failed in Python with AttributeError.
    # After:  Python has the same two methods. Like in Scala, they return exactly the
    #         same numbers as variance()/stdev() (dividing by N); the point is the
    #         explicit name. "variance" alone is ambiguous (N or N-1?), so with these a
    #         reader can tell population statistics apart from sampleVariance()/sampleStdev().
    # ----------------------------------------------------------------------------------
    def popVariance(self) -> float:
        """
        Return the population variance of the values, which divides by N.

        This is the same value as :meth:`variance`, under the explicit name used by
        the Scala ``StatCounter``.

        .. versionadded:: 5.0.0

        Returns
        -------
        float
            the population variance, or NaN if there are no values

        See Also
        --------
        StatCounter.sampleVariance

        Examples
        --------
        >>> StatCounter([1.0, 2.0, 3.0, 4.0]).popVariance()
        1.25
        """
        # Reuse the existing method so the two can never disagree.
        return self.variance()

    def popStdev(self) -> float:
        """
        Return the population standard deviation of the values, which divides by N.

        This is the same value as :meth:`stdev`, under the explicit name used by
        the Scala ``StatCounter``.

        .. versionadded:: 5.0.0

        Returns
        -------
        float
            the population standard deviation, or NaN if there are no values

        See Also
        --------
        StatCounter.sampleStdev

        Examples
        --------
        >>> StatCounter([1.0, 2.0, 3.0, 4.0]).popStdev()
        1.118033988749895
        """
        return self.stdev()

    # ----------------------------------------------------------------------------------
    # [Honors improvement 2] range()
    # Before: there was no range method. Users had to write s.max() - s.min(), and on an
    #         empty StatCounter that silently gives -inf - inf = -inf, which looks like a
    #         real (and very strange) answer.
    # After:  one call, and it returns NaN when there is no data, the same way
    #         variance() and stdev() already report "no answer" for empty input.
    # Why it helps: the spread of the data (largest minus smallest) is one of the first
    #         numbers people look at, and summary() below shows it too.
    # ----------------------------------------------------------------------------------
    def range(self) -> float:
        """
        Return the difference between the largest and smallest values.

        .. versionadded:: 5.0.0

        Returns
        -------
        float
            ``max() - min()``, or NaN if there are no values

        Examples
        --------
        >>> StatCounter([1.0, 2.0, 3.0, 4.0]).range()
        3.0
        >>> StatCounter().range()
        nan
        """
        if self.n == 0:
            # min() is +inf and max() is -inf until a value is merged in.
            return float("nan")
        return self.max() - self.min()

    # ----------------------------------------------------------------------------------
    # [Honors improvement 9] standardError() and coefficientOfVariation()
    # Before: both are standard follow-ups to mean and stdev, but users had to compute
    #         them by hand, e.g. s.sampleStdev() / math.sqrt(s.count()), and remember
    #         the edge cases (no data, a single value, a mean of zero) themselves.
    # After:  one call each, returning NaN when the answer is undefined, the same way
    #         variance() and range() already do.
    # Why it helps:
    #   - standardError() says how much the mean would move if the data were sampled
    #     again, so it is what you need to put error bars or a confidence interval
    #     (mean +/- 1.96 * standardError()) on rdd.stats().mean().
    #   - coefficientOfVariation() is stdev / mean, a unit-free measure of spread: it can
    #     compare, say, response times in ms with file sizes in bytes.
    # Design choice: coefficientOfVariation() uses the population stdev (divide by N),
    #         matching stdev() and scipy.stats.variation's default.
    # ----------------------------------------------------------------------------------
    def standardError(self) -> float:
        """
        Return the standard error of the mean: ``sampleStdev() / sqrt(count())``.

        .. versionadded:: 5.0.0

        Returns
        -------
        float
            the standard error of the mean, or NaN if there are fewer than two values

        See Also
        --------
        StatCounter.sampleStdev

        Examples
        --------
        >>> StatCounter([2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]).standardError()
        0.7559289460184544
        >>> StatCounter([3.0]).standardError()
        nan
        """
        if self.n <= 1:
            # sampleStdev() is already NaN here; return it explicitly so the intent
            # is clear and no division happens.
            return float("nan")
        return float(self.sampleStdev() / math.sqrt(self.n))

    def coefficientOfVariation(self) -> float:
        """
        Return the coefficient of variation: ``stdev() / mean()``.

        This is the population standard deviation relative to the mean, so it has no
        units and can compare the spread of data measured on different scales.

        .. versionadded:: 5.0.0

        Returns
        -------
        float
            the coefficient of variation, or NaN if there are no values or the mean
            is zero

        See Also
        --------
        StatCounter.stdev

        Examples
        --------
        >>> StatCounter([2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]).coefficientOfVariation()
        0.4
        >>> StatCounter([-1.0, 1.0]).coefficientOfVariation()
        nan
        """
        if self.n == 0 or self.mu == 0:
            # Dividing by a zero mean has no meaningful answer (it would be +/-inf,
            # or NaN when the stdev is also zero), so report "no answer" consistently.
            return float("nan")
        return float(self.stdev() / self.mu)

    # ----------------------------------------------------------------------------------
    # [Honors improvement 10] zScore(value)
    # Before: to ask "is this new value unusual?" against rdd.stats(), users wrote
    #         (x - s.mean()) / s.stdev() themselves. On a StatCounter whose values are all
    #         equal that divides by zero and gives inf or NaN depending on x, and on an
    #         empty one it silently uses the default mean of 0.0.
    # After:  one call, returning NaN whenever there is no spread to measure against.
    # Why it helps: a common pattern is to compute stats once over historical data, then
    #         flag new values with abs(stats.zScore(x)) > 3 as outliers. Combined with
    #         fromJSON() (improvement 8) the historical stats can be saved and reused.
    # Design choice: uses the population stdev (divide by N), the same as stdev(), so
    #         stats.zScore(x) == (x - stats.mean()) / stats.stdev() whenever it is defined.
    # ----------------------------------------------------------------------------------
    def zScore(self, value: float) -> float:
        """
        Return how many standard deviations ``value`` is above (or below) the mean.

        The result is ``(value - mean()) / stdev()``, using the population standard
        deviation. Negative results mean the value is below the mean.

        .. versionadded:: 5.0.0

        Parameters
        ----------
        value : float
            the value to score; it does not need to be one of the values counted

        Returns
        -------
        float
            the z-score of ``value``, or NaN if there are no values or they are all equal
            (the standard deviation is zero)

        See Also
        --------
        StatCounter.stdev

        Examples
        --------
        >>> stats = StatCounter([2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0])
        >>> stats.zScore(9.0)
        2.0
        >>> stats.zScore(3.0)
        -1.0
        >>> StatCounter([5.0, 5.0]).zScore(6.0)
        nan
        """
        stdev = self.stdev()
        # stdev is NaN for no values and 0 when every value is the same; in both cases
        # there is no scale to measure the distance in. "not stdev > 0" covers both,
        # because every comparison with NaN is False.
        if not stdev > 0:
            return float("nan")
        return float((value - self.mu) / stdev)

    # ----------------------------------------------------------------------------------
    # [Honors improvement 12] skewness() and kurtosis()
    # Before: mean and stdev describe where the data is and how spread out it is, but not
    #         its SHAPE. Two datasets with the same mean and stdev can look completely
    #         different. Computing the shape needed a second pass over all of the data,
    #         and could not be combined across partitions or with saved stats.
    # After:  StatCounter also keeps m3 and m4 (sums of cubed and fourth-power distances
    #         from the mean). They are updated in the same single pass as m2 and merged
    #         exactly by mergeStats(), so rdd.stats().skewness() costs no extra pass, and
    #         saved stats (toJSON/fromJSON, improvements 6 and 8) keep them too.
    # How to read them:
    #   - skewness: 0 means symmetric; > 0 means a long tail of large values (e.g.
    #     incomes, response times); < 0 means a long tail of small values.
    #   - kurtosis: "excess" kurtosis, so a normal distribution is 0; > 0 means more
    #     extreme outliers than a normal distribution, < 0 means fewer.
    # Design choice: these are the population (biased) versions, g1 and g2, matching
    #         variance()/stdev() dividing by N and scipy.stats.skew/kurtosis' defaults.
    # ----------------------------------------------------------------------------------
    def skewness(self) -> float:
        """
        Return the skewness of the values: how lopsided their distribution is.

        This is the population skewness ``g1 = sqrt(n) * m3 / m2 ** 1.5``, where ``m2``
        and ``m3`` are the sums of squared and cubed distances from the mean. It is 0
        for symmetric data, positive when there is a long tail of large values, and
        negative when there is a long tail of small values.

        .. versionadded:: 5.0.0

        Returns
        -------
        float
            the skewness, or NaN if there are no values or they are all equal

        See Also
        --------
        StatCounter.kurtosis

        Examples
        --------
        >>> StatCounter([1.0, 2.0, 3.0, 4.0]).skewness()
        0.0
        >>> StatCounter([1.0, 1.0, 1.0, 5.0]).skewness()
        1.1547005383792515
        """
        # m2 is 0 when every value is equal (and when there are none): there is no
        # spread, so there is no shape to describe. "not > 0" also catches NaN.
        if not self.m2 > 0:
            return float("nan")
        return float(math.sqrt(self.n) * self.m3 / self.m2**1.5)

    def kurtosis(self) -> float:
        """
        Return the excess kurtosis of the values: how heavy the tails are.

        This is the population excess kurtosis ``g2 = n * m4 / m2 ** 2 - 3``, where
        ``m2`` and ``m4`` are the sums of squared and fourth-power distances from the
        mean. Subtracting 3 makes a normal distribution score 0; positive values mean
        more extreme outliers than a normal distribution, negative values mean fewer.

        .. versionadded:: 5.0.0

        Returns
        -------
        float
            the excess kurtosis, or NaN if there are no values or they are all equal

        See Also
        --------
        StatCounter.skewness

        Examples
        --------
        >>> StatCounter([1.0, 2.0, 3.0, 4.0]).kurtosis()
        -1.36
        """
        if not self.m2 > 0:
            return float("nan")
        return float(self.n * self.m4 / (self.m2 * self.m2) - 3)

    # ----------------------------------------------------------------------------------
    # [Honors improvement 3] _summaryRows() and _formatStat()
    # Before: there was no shared description of "all the statistics", so each output
    #         format would have to list them again (and could drift apart).
    # After:  summary(), _repr_html_(), toJSON() and toPandas() are all built from this
    #         one ordered list, so they always show the same statistics in the same order.
    # Design choice: the labels are the method names (variance vs sampleVariance), and
    #         this deliberately does NOT use asDict(). asDict(sample=...) has its sample
    #         and population branches swapped (asDict() returns the N-1 numbers), and an
    #         existing test locks that behavior in, so building on it would print
    #         mislabeled numbers. Calling each method directly avoids that ambiguity.
    # ----------------------------------------------------------------------------------
    def _summaryRows(self) -> List[Tuple[str, float]]:
        """Return every statistic as an ordered list of ``(name, value)`` pairs."""
        return [
            ("count", self.count()),
            ("mean", self.mean()),
            ("sum", self.sum()),
            # float() because, without numpy installed, min/max keep the caller's own
            # type (e.g. int 1 instead of 1.0); this keeps every non-count value a float.
            ("min", float(self.min())),
            ("max", float(self.max())),
            ("range", self.range()),
            ("variance", self.variance()),
            ("sampleVariance", self.sampleVariance()),
            ("stdev", self.stdev()),
            ("sampleStdev", self.sampleStdev()),
        ]

    @staticmethod
    def _formatStat(value: float) -> str:
        """Format one statistic for display: counts as whole numbers, others to 4 places."""
        if isinstance(value, int):
            return str(value)
        # "%.4f" also handles the special values: it prints nan, inf and -inf.
        return "%.4f" % value

    # ----------------------------------------------------------------------------------
    # [Honors improvement 4] summary()
    # Before: print(rdd.stats()) gave one long line with full float precision and only
    #         five statistics; sum, range and the sample statistics were not shown.
    # After:  a readable table with one statistic per line and aligned values, similar
    #         to pandas' describe(). It returns a string (instead of printing) so callers
    #         can also log it or write it to a file.
    # ----------------------------------------------------------------------------------
    def summary(self) -> str:
        """
        Return all of the statistics as a readable, aligned text table.

        .. versionadded:: 5.0.0

        Returns
        -------
        str
            one line per statistic; print it to display the table

        Examples
        --------
        >>> print(StatCounter([1.0, 2.0, 3.0, 4.0]).summary())
        count                    4
        mean                2.5000
        sum                10.0000
        min                 1.0000
        max                 4.0000
        range               3.0000
        variance            1.2500
        sampleVariance      1.6667
        stdev               1.1180
        sampleStdev         1.2910
        """
        lines = []
        for name, value in self._summaryRows():
            # %-15s pads the name on the right to 15 characters (the longest name,
            # "sampleVariance", is 14), and %10s pads the value on the left, so the
            # names line up on the left and the numbers line up on the right.
            lines.append("%-15s %10s" % (name, StatCounter._formatStat(value)))
        return "\n".join(lines)

    # ----------------------------------------------------------------------------------
    # [Honors improvement 5] _repr_html_()
    # Before: in a Jupyter notebook, evaluating rdd.stats() showed the plain one-line
    #         repr. SparkContext and DataFrame already define _repr_html_, but
    #         StatCounter did not.
    # After:  Jupyter automatically calls _repr_html_() when an object is the last
    #         expression in a cell, so rdd.stats() now renders as a two-column table.
    #         Nothing changes outside notebooks.
    # ----------------------------------------------------------------------------------
    def _repr_html_(self) -> str:
        """Return an HTML table of the statistics, for display in Jupyter notebooks."""
        # The names are fixed strings and the values are formatted numbers, so nothing
        # here can contain HTML special characters that would need escaping.
        rows = "".join(
            "<tr><th>%s</th><td>%s</td></tr>" % (name, StatCounter._formatStat(value))
            for name, value in self._summaryRows()
        )
        return "<table><tr><th>statistic</th><th>value</th></tr>%s</table>" % rows

    # ----------------------------------------------------------------------------------
    # [Honors improvement 6] toJSON()
    # Before: to save or send the statistics, users called json.dumps(stats.asDict()).
    #         That silently writes NaN and Infinity (which StatCounter returns for empty
    #         or single-value data), and those are not valid JSON, so strict parsers
    #         (JavaScript's JSON.parse, many web APIs) reject the output.
    # After:  one call that always produces valid JSON: NaN and +/-inf become null.
    #         The output also has a "state" section with the seven numbers StatCounter
    #         keeps internally (see improvement 8), so the JSON can be loaded back.
    # ----------------------------------------------------------------------------------
    def toJSON(self) -> str:
        """
        Return all of the statistics as a JSON object string.

        Values that are NaN or infinite (for example the variance of an empty
        StatCounter) are written as ``null``, so the result is always valid JSON.

        The object also contains a ``"state"`` entry holding the exact internal
        state of this StatCounter. :meth:`fromJSON` uses it to rebuild an identical
        StatCounter, which can then be merged with new data.

        .. versionadded:: 5.0.0

        Returns
        -------
        str
            a JSON object mapping each statistic's name to its value, plus ``"state"``

        See Also
        --------
        StatCounter.fromJSON

        Examples
        --------
        >>> StatCounter([1.0, 2.0, 3.0, 4.0]).toJSON()  # doctest: +ELLIPSIS
        '{"count": 4, "mean": 2.5, "sum": 10.0, "min": 1.0, "max": 4.0, "range": 3.0, ...}'
        >>> StatCounter().toJSON()  # doctest: +ELLIPSIS
        '{"count": 0, "mean": 0.0, "sum": 0.0, "min": null, "max": null, "range": null, ...}'
        """
        result: Dict[str, Any] = {}
        for name, value in self._summaryRows():
            # math.isfinite is False for nan, inf and -inf; JSON has no way to write
            # those, so null ("no value") is the honest replacement.
            result[name] = value if math.isfinite(value) else None

        # [Honors improvement 8] Save the internal state as well. The statistics above
        # are rounded results (e.g. stdev is a square root), and you cannot get the
        # running sums back from them exactly. These seven numbers are everything
        # StatCounter stores, so fromJSON() can rebuild it with nothing lost.
        result["state"] = {
            "n": self.n,
            "mu": StatCounter._encodeFloat(self.mu),
            "m2": StatCounter._encodeFloat(self.m2),
            "m3": StatCounter._encodeFloat(self.m3),  # [Honors improvement 12]
            "m4": StatCounter._encodeFloat(self.m4),  # [Honors improvement 12]
            "minValue": StatCounter._encodeFloat(self.minValue),
            "maxValue": StatCounter._encodeFloat(self.maxValue),
        }
        return json.dumps(result)

    # ----------------------------------------------------------------------------------
    # [Honors improvement 8] fromJSON(), with _encodeFloat() and _STATE_FIELDS
    # Before: once a StatCounter was saved anywhere (a file, a database, a message queue),
    #         it could not be turned back into a StatCounter. To combine yesterday's
    #         stats with today's you had to re-read and re-process ALL the old data.
    # After:  StatCounter.fromJSON(saved_text) rebuilds the exact StatCounter, and
    #         because StatCounter is mergeable (that is how Spark combines the results of
    #         each partition), it can be merged with new stats:
    #             total = StatCounter.fromJSON(yesterday_json).mergeStats(today_stats)
    #         This is the same idea as a MapReduce combiner: keep small partial results
    #         and merge them, instead of recomputing from the raw data.
    # Design choice: an empty StatCounter has min = +inf and max = -inf, which are not
    #         valid JSON. Instead of null (which would lose which one it was), the state
    #         stores them as the strings "inf", "-inf" or "nan". Python's float()
    #         reads those strings directly, so loading is exact and the JSON stays valid.
    # ----------------------------------------------------------------------------------

    # The seven numbers StatCounter keeps internally (see __init__), in the order they
    # appear in the "state" section of toJSON().
    _STATE_FIELDS = ("n", "mu", "m2", "m3", "m4", "minValue", "maxValue")

    @staticmethod
    def _encodeFloat(value: float) -> Union[float, str]:
        """Return value as a JSON-safe float, or as "inf", "-inf" or "nan" if not finite."""
        if math.isfinite(value):
            return float(value)  # float() also turns numpy.float64 into a plain float
        return str(float(value))  # str(float("inf")) == "inf", and float("inf") reads it back

    @classmethod
    def fromJSON(cls, text: str) -> "StatCounter":
        """
        Rebuild a StatCounter from a string produced by :meth:`toJSON`.

        The result is identical to the StatCounter that was saved, so it can be used
        like any other StatCounter, including merging it with new statistics.

        .. versionadded:: 5.0.0

        Parameters
        ----------
        text : str
            a JSON string returned by :meth:`toJSON`

        Returns
        -------
        :class:`StatCounter`
            a StatCounter with the same internal state as the one that was saved

        Raises
        ------
        ValueError
            if ``text`` is not JSON produced by :meth:`toJSON`

        See Also
        --------
        StatCounter.toJSON
        StatCounter.mergeStats

        Examples
        --------
        >>> saved = StatCounter([1.0, 2.0]).toJSON()
        >>> restored = StatCounter.fromJSON(saved)
        >>> restored.mergeStats(StatCounter([3.0, 4.0])).mean()
        2.5
        """
        try:
            data = json.loads(text)
        except ValueError as e:  # json.JSONDecodeError is a subclass of ValueError
            raise ValueError("StatCounter.fromJSON: input is not valid JSON: %s" % e) from e

        # Check the shape before reading it, so mistakes get a clear message instead of
        # a confusing KeyError or TypeError.
        if not isinstance(data, dict) or not isinstance(data.get("state"), dict):
            raise ValueError(
                'StatCounter.fromJSON: missing the "state" section; '
                "the input must come from StatCounter.toJSON()"
            )
        state = data["state"]
        missing = [field for field in cls._STATE_FIELDS if field not in state]
        if missing:
            raise ValueError(
                'StatCounter.fromJSON: the "state" section is missing %s' % ", ".join(missing)
            )

        # Start from an empty StatCounter (so the numpy/math helpers set up in __init__
        # exist), then put the saved numbers back. float() accepts both numbers and the
        # "inf"/"-inf"/"nan" strings written by _encodeFloat().
        stats = cls()
        stats.n = int(state["n"])
        stats.mu = float(state["mu"])
        stats.m2 = float(state["m2"])
        stats.m3 = float(state["m3"])
        stats.m4 = float(state["m4"])
        stats.minValue = float(state["minValue"])
        stats.maxValue = float(state["maxValue"])
        return stats

    # ----------------------------------------------------------------------------------
    # [Honors improvement 7] toPandas()
    # Before: there was no direct way to get the statistics into pandas, the usual
    #         Python tool for tables and plots (DataFrame already has toPandas()).
    # After:  one call returns a pandas Series indexed by statistic name, ready for
    #         .plot(), .round(), or joining with other results.
    # Design choice: pandas is imported inside the method (lazily), so it stays an
    #         optional dependency; users without pandas only get an error if they call
    #         this method. require_minimum_pandas_version() gives Spark's standard error
    #         message if pandas is missing or too old.
    # ----------------------------------------------------------------------------------
    def toPandas(self) -> "pd.Series":
        """
        Return all of the statistics as a pandas Series indexed by statistic name.

        All values are stored as floats, so ``count`` appears as, e.g., ``4.0``.

        .. versionadded:: 5.0.0

        Returns
        -------
        :class:`pandas.Series`
            a float Series named ``"stats"``

        Notes
        -----
        This method requires pandas to be installed.

        Examples
        --------
        >>> print(StatCounter([1.0, 2.0, 3.0, 4.0]).toPandas()["range"])
        3.0
        """
        from pyspark.sql.pandas.utils import require_minimum_pandas_version

        require_minimum_pandas_version()

        import pandas as pd

        rows = self._summaryRows()
        return pd.Series(
            [value for _, value in rows],
            index=[name for name, _ in rows],
            name="stats",
            dtype="float64",  # one dtype for the whole Series, so count becomes 4.0
        )
