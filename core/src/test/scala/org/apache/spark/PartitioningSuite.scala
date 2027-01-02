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

package org.apache.spark

import scala.collection.mutable.ArrayBuffer
import scala.math.abs

import org.scalatest.PrivateMethodTester

import org.apache.spark.internal.config._
import org.apache.spark.rdd.RDD
import org.apache.spark.util.ArrayImplicits._
import org.apache.spark.util.StatCounter

class PartitioningSuite extends SparkFunSuite with SharedSparkContext with PrivateMethodTester {

  test("HashPartitioner equality") {
    val p2 = new HashPartitioner(2)
    val p4 = new HashPartitioner(4)
    val anotherP4 = new HashPartitioner(4)
    assert(p2 === p2)
    assert(p4 === p4)
    assert(p2 != p4)
    assert(p4 != p2)
    assert(p4 === anotherP4)
    assert(anotherP4 === p4)
  }

  test("RangePartitioner equality") {
    // Make an RDD where all the elements are the same so that the partition range bounds
    // are deterministically all the same.
    val rdd = sc.parallelize(Seq(1, 1, 1, 1)).map(x => (x, x))

    val p2 = new RangePartitioner(2, rdd)
    val p4 = new RangePartitioner(4, rdd)
    val anotherP4 = new RangePartitioner(4, rdd)
    val descendingP2 = new RangePartitioner(2, rdd, false)
    val descendingP4 = new RangePartitioner(4, rdd, false)

    assert(p2 === p2)
    assert(p4 === p4)
    assert(p2 === p4)
    assert(p4 === anotherP4)
    assert(anotherP4 === p4)
    assert(descendingP2 === descendingP2)
    assert(descendingP4 === descendingP4)
    assert(descendingP2 === descendingP4)
    assert(p2 != descendingP2)
    assert(p4 != descendingP4)
    assert(descendingP2 != p2)
    assert(descendingP4 != p4)
  }

  test("RangePartitioner getPartition") {
    val rdd = sc.parallelize(1.to(2000)).map(x => (x, x))
    // We have different behaviour of getPartition for partitions with less than 1000 and more than
    // 1000 partitions.
    val partitionSizes = List(1, 2, 10, 100, 500, 1000, 1500)
    val partitioners = partitionSizes.map(p => (p, new RangePartitioner(p, rdd)))
    val decoratedRangeBounds = PrivateMethod[Array[Int]](Symbol("rangeBounds"))
    partitioners.foreach { case (numPartitions, partitioner) =>
      val rangeBounds = partitioner.invokePrivate(decoratedRangeBounds())
      for (element <- 1 to 1000) {
        val partition = partitioner.getPartition(element)
        if (numPartitions > 1) {
          if (partition < rangeBounds.length) {
            assert(element <= rangeBounds(partition))
          }
          if (partition > 0) {
            assert(element > rangeBounds(partition - 1))
          }
        } else {
          assert(partition === 0)
        }
      }
    }
  }

  test("RangePartitioner for keys that are not Comparable (but with Ordering)") {
    // Row does not extend Comparable, but has an implicit Ordering defined.
    implicit object RowOrdering extends Ordering[Item] {
      override def compare(x: Item, y: Item): Int = x.value - y.value
    }

    val rdd = sc.parallelize(1 to 4500).map(x => (Item(x), Item(x)))
    val partitioner = new RangePartitioner(1500, rdd)
    partitioner.getPartition(Item(100))
  }

  test("RangPartitioner.sketch") {
    val rdd = sc.makeRDD(0 until 20, 20).flatMap { i =>
      val random = new java.util.Random(i)
      Iterator.fill(i)(random.nextDouble())
    }.cache()
    val sampleSizePerPartition = 10
    val (count, sketched) = RangePartitioner.sketch(rdd, sampleSizePerPartition)
    assert(count === rdd.count())
    sketched.foreach { case (idx, n, sample) =>
      assert(n === idx)
      assert(sample.length === math.min(n, sampleSizePerPartition))
    }
  }

  test("RangePartitioner.determineBounds") {
    assert(RangePartitioner.determineBounds(ArrayBuffer.empty[(Int, Float)], 10).isEmpty,
      "Bounds on an empty candidates set should be empty.")
    val candidates = ArrayBuffer(
      (0.7, 2.0f), (0.1, 1.0f), (0.4, 1.0f), (0.3, 1.0f), (0.2, 1.0f), (0.5, 1.0f), (1.0, 3.0f))
    assert(RangePartitioner.determineBounds(candidates, 3) === Array(0.4, 0.7))
  }

  test("RangePartitioner should run only one job if data is roughly balanced") {
    val rdd = sc.makeRDD(0 until 20, 20).flatMap { i =>
      val random = new java.util.Random(i)
      Iterator.fill(5000 * i)((random.nextDouble() + i, i))
    }.cache()
    for (numPartitions <- Seq(10, 20, 40)) {
      val partitioner = new RangePartitioner(numPartitions, rdd)
      assert(partitioner.numPartitions === numPartitions)
      val counts = rdd.keys.map(key => partitioner.getPartition(key)).countByValue().values
      assert(counts.max < 3.0 * counts.min)
    }
  }

  test("RangePartitioner should work well on unbalanced data") {
    val rdd = sc.makeRDD(0 until 20, 20).flatMap { i =>
      val random = new java.util.Random(i)
      Iterator.fill(20 * i * i * i)((random.nextDouble() + i, i))
    }.cache()
    for (numPartitions <- Seq(2, 4, 8)) {
      val partitioner = new RangePartitioner(numPartitions, rdd)
      assert(partitioner.numPartitions === numPartitions)
      val counts = rdd.keys.map(key => partitioner.getPartition(key)).countByValue().values
      assert(counts.max < 3.0 * counts.min)
    }
  }

  test("SPARK-61561: RangePartitioner bounds of skewed data do not depend on the RDD id") {
    // Partition 0 is re-sampled as imbalanced; partitions 1-7 fit their reservoir whole.
    val data = sc.makeRDD(0 until 8, 8).flatMap { i =>
      if (i == 0) Iterator.range(0, 70000) else Iterator.range(70000 + 100 * i, 70020 + 100 * i)
    }.cache()
    def partitioner(): RangePartitioner[Int, Int] = new RangePartitioner(4, data.map(x => (x, x)))
    val fixed = partitioner()
    // Same data, a fresh RDD each time: the fixed seeds give identical bounds.
    assert(fixed.numPartitions === 4 && fixed === partitioner())
    val key = LEGACY_RANGE_PARTITIONER_RDD_ID_SEED.key
    val prior = sc.conf.getOption(key)
    sc.conf.set(LEGACY_RANGE_PARTITIONER_RDD_ID_SEED, true)
    try {
      // The legacy RDD-id seed moves the bounds of the same data between executions.
      assert(partitioner() !== partitioner())
    } finally {
      prior.fold(sc.conf.remove(key))(sc.conf.set(key, _))
    }
  }

  test("SPARK-61561: RangePartitioners with different orderings are not equal") {
    // Both partitioners sample the same rows, so they can pick the same bound; they still route
    // keys differently and must not let a join skip its shuffle.
    val n = 1001
    val rdd = sc.parallelize(0 until n, 11).map(x => (x, x)).cache()
    val asc = new RangePartitioner(2, rdd)
    val desc = new RangePartitioner(2, rdd)(Ordering[Int].reverse, implicitly)
    // hashCode covers only the bounds and the direction, so equal hashes mean the same bounds.
    assert(asc.hashCode === desc.hashCode)
    assert(asc !== desc)
    assert(desc !== asc)
    assert(rdd.partitionBy(asc).join(rdd.partitionBy(desc)).count() === n)
  }

  test("SPARK-61561: one-partition RangePartitioners reuse existing partitioning") {
    val rdd = sc.parallelize(0 until 10000, 4).map(x => (x, x))
    def ordering: Ordering[Int] = new Ordering[Int] {
      override def compare(x: Int, y: Int): Int = java.lang.Integer.compare(x, y)
    }
    val first = new RangePartitioner(1, rdd)(ordering, implicitly)
    val second = new RangePartitioner(1, rdd)(ordering, implicitly)

    assert(first.getPartition(0) === 0)
    assert(second.getPartition(9999) === 0)
    assert(first === second)
    assert(first.hashCode === second.hashCode)

    val partitioned = rdd.partitionBy(first)
    assert(partitioned.partitionBy(second) eq partitioned)
  }

  test("RangePartitioner should return a single partition for empty RDDs") {
    val empty1 = sc.emptyRDD[(Int, Double)]
    val partitioner1 = new RangePartitioner(0, empty1)
    assert(partitioner1.numPartitions === 1)
    val empty2 = sc.makeRDD(0 until 2, 2).flatMap(i => Seq.empty[(Int, Double)])
    val partitioner2 = new RangePartitioner(2, empty2)
    assert(partitioner2.numPartitions === 1)
  }

  test("HashPartitioner not equal to RangePartitioner") {
    val rdd = sc.parallelize(1 to 10).map(x => (x, x))
    val rangeP2 = new RangePartitioner(2, rdd)
    val hashP2 = new HashPartitioner(2)
    assert(rangeP2 === rangeP2)
    assert(hashP2 === hashP2)
    assert(hashP2 !== rangeP2)
    assert(rangeP2 !== hashP2)
  }

  test("partitioner preservation") {
    val rdd = sc.parallelize(1 to 10, 4).map(x => (x, x))

    val grouped2 = rdd.groupByKey(2)
    val grouped4 = rdd.groupByKey(4)
    val reduced2 = rdd.reduceByKey(_ + _, 2)
    val reduced4 = rdd.reduceByKey(_ + _, 4)

    assert(rdd.partitioner === None)

    assert(grouped2.partitioner === Some(new HashPartitioner(2)))
    assert(grouped4.partitioner === Some(new HashPartitioner(4)))
    assert(reduced2.partitioner === Some(new HashPartitioner(2)))
    assert(reduced4.partitioner === Some(new HashPartitioner(4)))

    assert(grouped2.groupByKey().partitioner  === grouped2.partitioner)
    assert(grouped2.groupByKey(3).partitioner !=  grouped2.partitioner)
    assert(grouped2.groupByKey(2).partitioner === grouped2.partitioner)
    assert(grouped4.groupByKey().partitioner  === grouped4.partitioner)
    assert(grouped4.groupByKey(3).partitioner !=  grouped4.partitioner)
    assert(grouped4.groupByKey(4).partitioner === grouped4.partitioner)

    assert(grouped2.join(grouped4).partitioner === grouped4.partitioner)
    assert(grouped2.leftOuterJoin(grouped4).partitioner === grouped4.partitioner)
    assert(grouped2.rightOuterJoin(grouped4).partitioner === grouped4.partitioner)
    assert(grouped2.fullOuterJoin(grouped4).partitioner === grouped4.partitioner)
    assert(grouped2.cogroup(grouped4).partitioner === grouped4.partitioner)

    assert(grouped2.join(reduced2).partitioner === grouped2.partitioner)
    assert(grouped2.leftOuterJoin(reduced2).partitioner === grouped2.partitioner)
    assert(grouped2.rightOuterJoin(reduced2).partitioner === grouped2.partitioner)
    assert(grouped2.fullOuterJoin(reduced2).partitioner === grouped2.partitioner)
    assert(grouped2.cogroup(reduced2).partitioner === grouped2.partitioner)

    assert(grouped2.map(_ => 1).partitioner === None)
    assert(grouped2.mapValues(_ => 1).partitioner === grouped2.partitioner)
    assert(grouped2.flatMapValues(_ => Seq(1)).partitioner === grouped2.partitioner)
    assert(grouped2.filter(_._1 > 4).partitioner === grouped2.partitioner)
  }

  test("partitioning Java arrays should fail") {
    val arrs: RDD[Array[Int]] =
      sc.parallelize(Array(1, 2, 3, 4).toImmutableArraySeq, 2).map(x => Array(x))
    val arrPairs: RDD[(Array[Int], Int)] =
      sc.parallelize(Array(1, 2, 3, 4).toImmutableArraySeq, 2).map(x => (Array(x), x))

    def verify(subCondition: String)(testFun: => Unit): Unit = {
      checkError(
        exception = intercept[SparkException](testFun),
        condition = s"UNSUPPORTED_ARRAY_KEY.$subCondition",
        sqlState = Some("0A000"))
    }

    // combineByKeyWithClassTag checks mapSideCombine before it looks at the partitioner, so the
    // calls below that leave mapSideCombine at its default report MAP_SIDE_COMBINE even though
    // they also end up with a HashPartitioner.
    verify("MAP_SIDE_COMBINE")(arrs.distinct())
    // We can't catch all usages of arrays, since they might occur inside other collections:
    // assert(fails { arrPairs.distinct() })
    verify("HASH_PARTITIONER")(arrPairs.partitionBy(new HashPartitioner(2)))
    verify("HASH_PARTITIONER")(arrPairs.join(arrPairs))
    verify("HASH_PARTITIONER")(arrPairs.leftOuterJoin(arrPairs))
    verify("HASH_PARTITIONER")(arrPairs.rightOuterJoin(arrPairs))
    verify("HASH_PARTITIONER")(arrPairs.fullOuterJoin(arrPairs))
    verify("HASH_PARTITIONER")(arrPairs.groupByKey())
    verify("MAP_SIDE_COMBINE")(arrPairs.countByKey())
    // countByKeyApprox() is rejected by RDD.countByValueApprox, whose own array check is a
    // separate condition that is still legacy.
    checkError(
      exception = intercept[SparkException](arrPairs.countByKeyApprox(1)),
      condition = "_LEGACY_ERROR_TEMP_3015")
    verify("HASH_PARTITIONER")(arrPairs.cogroup(arrPairs))
    verify("HASH_PARTITIONER")(arrPairs.cogroup(arrPairs, arrPairs))
    verify("HASH_PARTITIONER")(arrPairs.cogroup(arrPairs, arrPairs, arrPairs))
    verify("HASH_PARTITIONER")(arrPairs.subtractByKey(arrPairs))
    verify("HASH_PARTITIONER")(arrPairs.subtractByKey(arrPairs, 2))
    verify("HASH_PARTITIONER")(arrPairs.subtractByKey(arrPairs, new HashPartitioner(2)))
    verify("HASH_PARTITIONER")(arrs.subtract(arrs))
    verify("HASH_PARTITIONER")(arrs.subtract(arrs, 2))
    verify("HASH_PARTITIONER")(arrs.subtract(arrs, new HashPartitioner(2)))
    val intArrOrdering: Ordering[Array[Int]] =
      (a: Array[Int], b: Array[Int]) => a.head.compare(b.head)
    verify("HASH_PARTITIONER")(
      RDD.rddToOrderedRDDFunctions(arrPairs)(intArrOrdering, implicitly, implicitly)
        .repartitionAndSortWithinPartitions(new HashPartitioner(2)))
    verify("REDUCE_BY_KEY_LOCALLY")(arrPairs.reduceByKeyLocally(_ + _))
    verify("MAP_SIDE_COMBINE")(arrPairs.reduceByKey(_ + _))
  }

  test("zero-length partitions should be correctly handled") {
    // Create RDD with some consecutive empty partitions (including the "first" one)
    val rdd: RDD[Double] = sc
        .parallelize(Array(-1.0, -1.0, -1.0, -1.0, 2.0, 4.0, -1.0, -1.0).toImmutableArraySeq, 8)
        .filter(_ >= 0.0)

    // Run the partitions, including the consecutive empty ones, through StatCounter
    val stats: StatCounter = rdd.stats()
    assert(abs(6.0 - stats.sum) < 0.01)
    assert(abs(6.0/2 - rdd.mean()) < 0.01)
    assert(abs(1.0 - rdd.variance()) < 0.01)
    assert(abs(1.0 - rdd.stdev()) < 0.01)
    assert(abs(rdd.variance() - rdd.popVariance()) < 1e-14)
    assert(abs(rdd.stdev() - rdd.popStdev()) < 1e-14)
    assert(abs(2.0 - rdd.sampleVariance()) < 1e-14)
    assert(abs(Math.sqrt(2.0) - rdd.sampleStdev()) < 1e-14)
    assert(stats.max === 4.0)
    assert(stats.min === 2.0)

    // Add other tests here for classes that should be able to handle empty partitions correctly
  }

  test("Number of elements in RDD is less than number of partitions") {
    val rdd = sc.parallelize(1 to 3).map(x => (x, x))
    val partitioner = new RangePartitioner(22, rdd)
    assert(partitioner.numPartitions === 3)
  }

  test("defaultPartitioner") {
    val rdd1 = sc.parallelize((1 to 1000).map(x => (x, x)), 150)
    val rdd2 = sc.parallelize(Seq((1, 2), (2, 3), (2, 4), (3, 4)))
      .partitionBy(new HashPartitioner(10))
    val rdd3 = sc.parallelize(Seq((1, 6), (7, 8), (3, 10), (5, 12), (13, 14)))
      .partitionBy(new HashPartitioner(100))
    val rdd4 = sc.parallelize(Seq((1, 2), (2, 3), (2, 4), (3, 4)))
      .partitionBy(new HashPartitioner(9))
    val rdd5 = sc.parallelize((1 to 10).map(x => (x, x)), 11)

    val partitioner1 = Partitioner.defaultPartitioner(rdd1, rdd2)
    val partitioner2 = Partitioner.defaultPartitioner(rdd2, rdd3)
    val partitioner3 = Partitioner.defaultPartitioner(rdd3, rdd1)
    val partitioner4 = Partitioner.defaultPartitioner(rdd1, rdd2, rdd3)
    val partitioner5 = Partitioner.defaultPartitioner(rdd4, rdd5)

    assert(partitioner1.numPartitions == rdd1.getNumPartitions)
    assert(partitioner2.numPartitions == rdd3.getNumPartitions)
    assert(partitioner3.numPartitions == rdd3.getNumPartitions)
    assert(partitioner4.numPartitions == rdd3.getNumPartitions)
    assert(partitioner5.numPartitions == rdd4.getNumPartitions)
  }

  test("defaultPartitioner when defaultParallelism is set") {
    assert(!sc.conf.contains(DEFAULT_PARALLELISM.key))
    try {
      sc.conf.set(DEFAULT_PARALLELISM.key, "4")

      val rdd1 = sc.parallelize((1 to 1000).map(x => (x, x)), 150)
      val rdd2 = sc.parallelize(Seq((1, 2), (2, 3), (2, 4), (3, 4)))
        .partitionBy(new HashPartitioner(10))
      val rdd3 = sc.parallelize(Seq((1, 6), (7, 8), (3, 10), (5, 12), (13, 14)))
        .partitionBy(new HashPartitioner(100))
      val rdd4 = sc.parallelize(Seq((1, 2), (2, 3), (2, 4), (3, 4)))
        .partitionBy(new HashPartitioner(9))
      val rdd5 = sc.parallelize((1 to 10).map(x => (x, x)), 11)
      val rdd6 = sc.parallelize(Seq((1, 2), (2, 3), (2, 4), (3, 4)))
        .partitionBy(new HashPartitioner(3))

      val partitioner1 = Partitioner.defaultPartitioner(rdd1, rdd2)
      val partitioner2 = Partitioner.defaultPartitioner(rdd2, rdd3)
      val partitioner3 = Partitioner.defaultPartitioner(rdd3, rdd1)
      val partitioner4 = Partitioner.defaultPartitioner(rdd1, rdd2, rdd3)
      val partitioner5 = Partitioner.defaultPartitioner(rdd4, rdd5)
      val partitioner6 = Partitioner.defaultPartitioner(rdd5, rdd5)
      val partitioner7 = Partitioner.defaultPartitioner(rdd1, rdd6)

      assert(partitioner1.numPartitions == rdd2.getNumPartitions)
      assert(partitioner2.numPartitions == rdd3.getNumPartitions)
      assert(partitioner3.numPartitions == rdd3.getNumPartitions)
      assert(partitioner4.numPartitions == rdd3.getNumPartitions)
      assert(partitioner5.numPartitions == rdd4.getNumPartitions)
      assert(partitioner6.numPartitions == sc.defaultParallelism)
      assert(partitioner7.numPartitions == sc.defaultParallelism)
    } finally {
      sc.conf.remove(DEFAULT_PARALLELISM.key)
    }
  }
}


private sealed case class Item(value: Int)
