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
package org.apache.spark.ml.fpm

import scala.collection.mutable

import org.apache.spark.SparkFunSuite
import org.apache.spark.ml.param.ParamsSuite
import org.apache.spark.ml.util.{DefaultReadWriteTest, MLTestingUtils}
import org.apache.spark.mllib.util.MLlibTestSparkContext
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted}
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

class FPGrowthSuite extends SparkFunSuite with MLlibTestSparkContext with DefaultReadWriteTest {

  @transient var dataset: Dataset[_] = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    dataset = FPGrowthSuite.getFPGrowthData(spark)
  }

  test("FPGrowth fit and transform with different data types") {
    Array(IntegerType, StringType, ShortType, LongType, ByteType).foreach { dt =>
      val data = dataset.withColumn("items", col("items").cast(ArrayType(dt)))
      val model = new FPGrowth().setMinSupport(0.5).fit(data)
      val generatedRules = model.setMinConfidence(0.5).associationRules
      val expectedRules = spark.createDataFrame(Seq(
        (Array("2"), Array("1"), 1.0, 1.0, 0.75),
        (Array("1"), Array("2"), 0.75, 1.0, 0.75)
      )).toDF("antecedent", "consequent", "confidence", "lift", "support")
        .withColumn("antecedent", col("antecedent").cast(ArrayType(dt)))
        .withColumn("consequent", col("consequent").cast(ArrayType(dt)))
      assert(expectedRules.sort("antecedent").rdd.collect().sameElements(
        generatedRules.sort("antecedent").rdd.collect()))

      val transformed = model.transform(data)
      val expectedTransformed = spark.createDataFrame(Seq(
        (0, Array("1", "2"), Array.emptyIntArray),
        (0, Array("1", "2"), Array.emptyIntArray),
        (0, Array("1", "2"), Array.emptyIntArray),
        (0, Array("1", "3"), Array(2))
      )).toDF("id", "items", "prediction")
        .withColumn("items", col("items").cast(ArrayType(dt)))
        .withColumn("prediction", col("prediction").cast(ArrayType(dt)))
      assert(expectedTransformed.collect().toSet.equals(
        transformed.collect().toSet))
    }
  }

  test("FPGrowth associationRules") {
    val dataset = spark.createDataFrame(Seq(
        (1, Array("1", "2")),
        (2, Array("3")),
        (3, Array("4", "5")),
        (4, Array("1", "2", "3")),
        (5, Array("2"))
      )).toDF("id", "items")
    val model = new FPGrowth().setMinSupport(0.1).setMinConfidence(0.1).fit(dataset)
    val expectedRules = spark.createDataFrame(Seq(
      (Array("2"), Array("1"), 0.6666666666666666, 1.6666666666666665, 0.4),
      (Array("2"), Array("3"), 0.3333333333333333, 0.8333333333333333, 0.2),
      (Array("3"), Array("1"), 0.5, 1.25, 0.2),
      (Array("3"), Array("2"), 0.5, 0.8333333333333334, 0.2),
      (Array("1", "3"), Array("2"), 1.0, 1.6666666666666667, 0.2),
      (Array("1", "2"), Array("3"), 0.5, 1.25, 0.2),
      (Array("4"), Array("5"), 1.0, 5.0, 0.2),
      (Array("5"), Array("4"), 1.0, 5.0, 0.2),
      (Array("1"), Array("3"), 0.5, 1.25, 0.2),
      (Array("1"), Array("2"), 1.0, 1.6666666666666667, 0.4),
      (Array("3", "2"), Array("1"), 1.0, 2.5, 0.2)
    )).toDF("antecedent", "consequent", "confidence", "lift", "support")
    assert(expectedRules.collect().toSet.equals(model.associationRules.collect().toSet))
  }

  test("FPGrowth getFreqItems") {
    val model = new FPGrowth().setMinSupport(0.7).fit(dataset)
    val expectedFreq = spark.createDataFrame(Seq(
      (Array("1"), 4L),
      (Array("2"), 3L),
      (Array("1", "2"), 3L),
      (Array("2", "1"), 3L) // duplicate as the items sequence is not guaranteed
    )).toDF("items", "expectedFreq")
    val freqItems = model.freqItemsets

    val checkDF = freqItems.join(expectedFreq, "items")
    assert(checkDF.count() == 3 && checkDF.filter(col("freq") === col("expectedFreq")).count() == 3)
  }

  test("FPGrowth getFreqItems with Null") {
    val df = spark.createDataFrame(Seq(
      (1, Array("1", "2", "3", "5")),
      (2, Array("1", "2", "3", "4")),
      (3, null.asInstanceOf[Array[String]])
    )).toDF("id", "items")
    val model = new FPGrowth().setMinSupport(0.7).fit(dataset)
    val prediction = model.transform(df)
    assert(prediction.select("prediction").where("id=3").first().getSeq[String](0).isEmpty)
  }

  test("FPGrowth prediction should not contain duplicates") {
    // This should generate rule 1 -> 3, 2 -> 3
    val dataset = spark.createDataFrame(Seq(
      Array("1", "3"),
      Array("2", "3")
    ).map(Tuple1(_))).toDF("items")
    val model = new FPGrowth().fit(dataset)

    val prediction = model.transform(
      spark.createDataFrame(Seq(Tuple1(Array("1", "2")))).toDF("items")
    ).first().getAs[scala.collection.Seq[String]]("prediction")

    assert(prediction === Seq("3"))
  }

  test("FPGrowthModel setMinConfidence should affect rules generation and transform") {
    val model = new FPGrowth().setMinSupport(0.1).setMinConfidence(0.1).fit(dataset)
    val oldRulesNum = model.associationRules.count()
    val oldPredict = model.transform(dataset)

    model.setMinConfidence(0.8765)
    assert(oldRulesNum > model.associationRules.count())
    assert(!model.transform(dataset).collect().toSet.equals(oldPredict.collect().toSet))

    // association rules should stay the same for same minConfidence
    model.setMinConfidence(0.1)
    assert(oldRulesNum === model.associationRules.count())
    assert(model.transform(dataset).collect().toSet.equals(oldPredict.collect().toSet))
  }

  test("FPGrowth parameter check") {
    val fpGrowth = new FPGrowth().setMinSupport(0.4567)
    assert(fpGrowth.getIntermediateStorageLevel === "MEMORY_AND_DISK")
    fpGrowth.setIntermediateStorageLevel("DISK_ONLY")
    val model = fpGrowth.fit(dataset)
      .setMinConfidence(0.5678)
    assert(fpGrowth.getMinSupport === 0.4567)
    assert(fpGrowth.getIntermediateStorageLevel === "DISK_ONLY")
    assert(model.getMinConfidence === 0.5678)
    assert(model.getIntermediateStorageLevel === "DISK_ONLY")
    // numPartitions should not have default value.
    assert(fpGrowth.isDefined(fpGrowth.numPartitions) === false)
    MLTestingUtils.checkCopyAndUids(fpGrowth, model)
    ParamsSuite.checkParams(fpGrowth)
    ParamsSuite.checkParams(model)

    intercept[IllegalArgumentException] {
      new FPGrowth().setIntermediateStorageLevel("NONE")
    }
    intercept[IllegalArgumentException] {
      new FPGrowth().setIntermediateStorageLevel("no_such_a_level")
    }
  }

  test("FPGrowthModel estimated size") {
    val model = new FPGrowth().setMinSupport(0.5).fit(dataset)
    val maxSize = 1024 * 16
    assert(
      model.estimatedSize < maxSize,
      s"Estimation (${model.estimatedSize}) should be less than $maxSize")
  }

  test("read/write") {
    def checkModelData(model: FPGrowthModel, model2: FPGrowthModel): Unit = {
      assert(model.freqItemsets.collect().toSet.equals(
        model2.freqItemsets.collect().toSet))
      assert(model.associationRules.collect().toSet.equals(
        model2.associationRules.collect().toSet))
      assert(model.setMinConfidence(0.9).associationRules.collect().toSet.equals(
        model2.setMinConfidence(0.9).associationRules.collect().toSet))
    }
    val fPGrowth = new FPGrowth()
    testEstimatorAndModelReadWrite(fPGrowth, dataset, FPGrowthSuite.allParamSettings,
      FPGrowthSuite.allParamSettings, checkModelData)
  }

  test("FPGrowth intermediateStorageLevel") {
    val storageLevels = mutable.ArrayBuffer.empty[StorageLevel]
    val listener = new SparkListener {
      override def onStageCompleted(stageCompleted: SparkListenerStageCompleted): Unit = {
        storageLevels ++= stageCompleted.stageInfo.rddInfos.map(_.storageLevel)
      }
    }
    sc.addSparkListener(listener)
    try {
      val model = new FPGrowth()
        .setMinSupport(0.5)
        .setIntermediateStorageLevel("DISK_ONLY")
        .fit(dataset)
      assert(model.getIntermediateStorageLevel === "DISK_ONLY")
      sc.listenerBus.waitUntilEmpty()
      assert(storageLevels.contains(StorageLevel.DISK_ONLY))
    } finally {
      sc.removeSparkListener(listener)
    }
  }
}

object FPGrowthSuite {

  def getFPGrowthData(spark: SparkSession): DataFrame = {
    spark.createDataFrame(Seq(
      (0, Array("1", "2")),
      (0, Array("1", "2")),
      (0, Array("1", "2")),
      (0, Array("1", "3"))
    )).toDF("id", "items")
  }

  /**
   * Mapping from all Params to valid settings which differ from the defaults.
   * This is useful for tests which need to exercise all Params, such as save/load.
   * This excludes input columns to simplify some tests.
   */
  val allParamSettings: Map[String, Any] = Map(
    "minSupport" -> 0.321,
    "minConfidence" -> 0.456,
    "numPartitions" -> 5,
    "predictionCol" -> "myPrediction",
    "intermediateStorageLevel" -> "DISK_ONLY"
  )
}
