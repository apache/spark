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

import tempfile

import pyspark.sql.functions as sf
from pyspark.errors import IllegalArgumentException
from pyspark.ml.fpm import (
    FPGrowth,
    FPGrowthModel,
    PrefixSpan,
)
from pyspark.sql import Row
from pyspark.testing.sqlutils import ReusedSQLTestCase


class FPMTestsMixin:
    def test_fp_growth(self):
        df = self.spark.createDataFrame(
            [
                ["r z h k p"],
                ["z y x w v u t s"],
                ["s x o n r"],
                ["x z y m t s q e"],
                ["z"],
                ["x z y r q t p"],
            ],
            ["items"],
        ).select(sf.split("items", " ").alias("items"))

        self.assertEqual(FPGrowth().getIntermediateStorageLevel(), "MEMORY_AND_DISK")
        fp = FPGrowth(minSupport=0.2, minConfidence=0.7, intermediateStorageLevel="DISK_ONLY")
        fp.setNumPartitions(1)
        self.assertEqual(fp.getMinSupport(), 0.2)
        self.assertEqual(fp.getMinConfidence(), 0.7)
        self.assertEqual(fp.getNumPartitions(), 1)
        self.assertEqual(fp.getIntermediateStorageLevel(), "DISK_ONLY")
        fp.setParams(intermediateStorageLevel="MEMORY_ONLY")
        self.assertEqual(fp.getIntermediateStorageLevel(), "MEMORY_ONLY")
        fp.setIntermediateStorageLevel("DISK_ONLY")
        self.assertEqual(fp.getIntermediateStorageLevel(), "DISK_ONLY")

        model = fp.fit(df)
        self.assertEqual(fp.uid, model.uid)
        self.assertEqual(model.getIntermediateStorageLevel(), "DISK_ONLY")
        self.assertEqual(model.freqItemsets.columns, ["items", "freq"])
        self.assertEqual(model.freqItemsets.count(), 54)

        self.assertEqual(
            model.associationRules.columns,
            ["antecedent", "consequent", "confidence", "lift", "support"],
        )
        self.assertEqual(model.associationRules.count(), 89)

        output = model.transform(df)
        self.assertEqual(output.columns, ["items", "prediction"])
        self.assertEqual(output.count(), 6)

        # save & load
        with tempfile.TemporaryDirectory(prefix="fp_growth") as d:
            fp.write().overwrite().save(d)
            fp2 = FPGrowth.load(d)
            self.assertEqual(fp2.getIntermediateStorageLevel(), "DISK_ONLY")
            self.assertEqual(str(fp), str(fp2))

            model.write().overwrite().save(d)
            model2 = FPGrowthModel.load(d)
            self.assertEqual(model2.getIntermediateStorageLevel(), "DISK_ONLY")
            self.assertEqual(str(model), str(model2))

    def test_prefix_span(self):
        spark = self.spark
        df = spark.createDataFrame(
            [
                Row(sequence=[[1, 2], [3]]),
                Row(sequence=[[1], [3, 2], [1, 2]]),
                Row(sequence=[[1, 2], [5]]),
                Row(sequence=[[6]]),
            ]
        )

        self.assertEqual(PrefixSpan().getIntermediateStorageLevel(), "MEMORY_AND_DISK")
        ps = PrefixSpan(intermediateStorageLevel="DISK_ONLY")
        self.assertEqual(ps.getIntermediateStorageLevel(), "DISK_ONLY")
        ps.setParams(intermediateStorageLevel="MEMORY_ONLY")
        self.assertEqual(ps.getIntermediateStorageLevel(), "MEMORY_ONLY")
        ps.setIntermediateStorageLevel("DISK_ONLY")
        self.assertEqual(ps.getIntermediateStorageLevel(), "DISK_ONLY")
        self.assertEqual(ps.copy().getIntermediateStorageLevel(), "DISK_ONLY")
        # Python accepts any level, so this error verifies forwarding to the JVM.
        with self.assertRaisesRegex(
            IllegalArgumentException, "intermediateStorageLevel given invalid value NONE"
        ):
            PrefixSpan(intermediateStorageLevel="NONE").findFrequentSequentialPatterns(df).collect()
        ps.setMinSupport(0.5)
        ps.setMaxPatternLength(5)

        self.assertEqual(ps.getMinSupport(), 0.5)
        self.assertEqual(ps.getMaxPatternLength(), 5)

        output = ps.findFrequentSequentialPatterns(df)
        self.assertEqual(output.columns, ["sequence", "freq"])
        self.assertEqual(output.count(), 5)

        head = output.sort("sequence").head()
        self.assertEqual(head.sequence, [[1]])
        self.assertEqual(head.freq, 3)


class FPMTests(FPMTestsMixin, ReusedSQLTestCase):
    pass


if __name__ == "__main__":
    from pyspark.testing import main

    main()
