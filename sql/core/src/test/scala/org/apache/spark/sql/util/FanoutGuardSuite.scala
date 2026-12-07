package org.apache.spark.sql.util

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.test.SharedSparkSession

class FanoutGuardSuite extends QueryTest with SharedSparkSession {
  import testImplicits._

  test("detects LEFT fan-out and fixes SUM(visits) from 10 to 8") {
    val listener = new FanoutDetectorListener()
    spark.listenerManager.register(listener)
    try {
      Seq((1, "Amelia", 2), (2, "Charles", 2), (3, "Wilbur", 4))
        .toDF("customer_id", "name", "visits").createOrReplaceTempView("customer")

      Seq((1, 25.0, 1), (2, 50.0, 1), (3, 75.0, 2), (4, 100.0, 3))
        .toDF("order_id", "amount", "customer_id").createOrReplaceTempView("orders_tbl")

      // Buggy fan-out: Amelia's 2 visits are duplicated -> raw SQL returns 10, guard returns 8
      val fixed = FanoutGuard.executeWithGuard(
        spark,
        "SELECT SUM(c.visits) FROM customer c LEFT JOIN orders_tbl o ON c.customer_id = o.customer_id",
        listener)
      assert(fixed.head.getLong(0) == 8L)

      // Safe join: summing right side (orders_tbl) has no fan-out -> returns 250.0 without re-run
      val safe = FanoutGuard.executeWithGuard(
        spark,
        "SELECT SUM(o.amount) FROM customer c LEFT JOIN orders_tbl o ON c.customer_id = o.customer_id",
        listener)
      assert(safe.head.getDouble(0) == 250.0)
    } finally {
      spark.listenerManager.unregister(listener)
    }
  }
}
