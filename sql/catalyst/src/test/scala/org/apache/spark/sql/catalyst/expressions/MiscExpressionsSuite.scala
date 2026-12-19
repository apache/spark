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

package org.apache.spark.sql.catalyst.expressions

import java.io.PrintStream
import java.util.UUID

import scala.util.Random

import org.apache.spark.{SparkFunSuite, SparkRuntimeException}
import org.apache.spark.sql.catalyst.analysis.TypeCheckResult.DataTypeMismatch
import org.apache.spark.sql.catalyst.util.TypeUtils.ordinalNumber
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

class MiscExpressionsSuite extends SparkFunSuite with ExpressionEvalHelper {

  test("RaiseError") {
    checkExceptionInExpression[RuntimeException](
      RaiseError(Literal("error message")),
      EmptyRow,
      "error message"
    )

    checkExceptionInExpression[RuntimeException](
      RaiseError(Literal.create(null, StringType)),
      EmptyRow,
      "[USER_RAISED_EXCEPTION] null"
    )

    // Expects a string
    assert(RaiseError(Literal(5)).checkInputDataTypes() ==
      DataTypeMismatch(
        errorSubClass = "UNEXPECTED_INPUT_TYPE",
        messageParameters = Map(
          "paramIndex" -> ordinalNumber(1),
          "requiredType" -> "\"MAP<STRING, STRING>\"",
          "inputSql" -> "\"map(errorMessage, 5)\"",
          "inputType" -> "\"MAP<STRING, INT>\""
        )
      )
    )
  }

  test("SPARK-58627: RaiseError is throwable") {
    assert(RaiseError(Literal("error!")).throwable)
  }

  test("SPARK-55109: RaiseError.sql uses single-argument form only for known error classes") {
    assert(RaiseError(Literal("error!")).sql === "raise_error('error!')")

    // A custom errorClass should NOT produce the single-argument form
    val customError = RaiseError(
      Literal("CUSTOM_ERROR"),
      CreateMap(Seq(Literal("errorMessage"), Literal("error!"))))
    assert(customError.sql === "raise_error('CUSTOM_ERROR', map('errorMessage', 'error!'))")
  }

  test("uuid") {
    checkEvaluation(Length(Uuid(Some(0))), 36)
    val r = new Random()
    val seed1 = Some(r.nextLong())
    assert(evaluateWithoutCodegen(Uuid(seed1)) === evaluateWithoutCodegen(Uuid(seed1)))
    assert(evaluateWithMutableProjection(Uuid(seed1)) ===
      evaluateWithMutableProjection(Uuid(seed1)))
    assert(evaluateWithUnsafeProjection(Uuid(seed1)) ===
      evaluateWithUnsafeProjection(Uuid(seed1)))

    val seed2 = Some(r.nextLong())
    assert(evaluateWithoutCodegen(Uuid(seed1)) !== evaluateWithoutCodegen(Uuid(seed2)))
    assert(evaluateWithMutableProjection(Uuid(seed1)) !==
      evaluateWithMutableProjection(Uuid(seed2)))
    assert(evaluateWithUnsafeProjection(Uuid(seed1)) !==
      evaluateWithUnsafeProjection(Uuid(seed2)))

    val seed3 = Literal.create(r.nextInt())
    assert(evaluateWithoutCodegen(new Uuid(seed3)) === evaluateWithoutCodegen(new Uuid(seed3)))
    assert(evaluateWithMutableProjection(new Uuid(seed3)) ===
      evaluateWithMutableProjection(new Uuid(seed3)))
    assert(evaluateWithUnsafeProjection(new Uuid(seed3)) ===
      evaluateWithUnsafeProjection(new Uuid(seed3)))
  }

  Seq(0L, 42L, Long.MinValue).foreach { seed =>
    test(s"uuid fresh copies own independent generators for seed $seed") {
      val original = Uuid(Some(seed))
      val first = original.freshCopyIfContainsStatefulExpression().asInstanceOf[Uuid]
      val second = original.freshCopyIfContainsStatefulExpression().asInstanceOf[Uuid]
      assert(first ne original)
      assert(second ne original)
      assert(first ne second)
      assert(first.randomSeed == original.randomSeed)
      original.initialize(0)
      first.initialize(0)
      second.initialize(0)
      for (_ <- 0 until 20) {
        val expected = original.eval()
        assert(first.eval() == expected)
        assert(second.eval() == expected)
      }
      first.initialize(1)
      assert(second.eval() == original.eval())
      val otherPartition = Uuid(Some(seed))
      otherPartition.initialize(1)
      assert(first.eval() == otherPartition.eval())
    }
  }

  test("uuidv7") {
    checkEvaluation(Length(UuidV7(Some(0))), 36)
    val before = System.currentTimeMillis()
    val r = new Random()
    for (seed1 <- Seq(Some(r.nextLong()), Some(Long.MinValue))) {
      val unsafeRow = evaluateWithUnsafeProjection(UuidV7(seed1))
      val values = Seq(
        evaluateWithoutCodegen(UuidV7(seed1)).toString,
        evaluateWithMutableProjection(UuidV7(seed1)).toString,
        unsafeRow.getUTF8String(0).toString,
        unsafeRow.getUTF8String(1).toString)
      val after = System.currentTimeMillis()
      values.foreach { s =>
        val parsed = UUID.fromString(s)
        assert(s === parsed.toString)
        assert(parsed.version() === 7)
        assert(parsed.variant() === 2)
        val ts = (parsed.getMostSignificantBits >>> 16) & 0xFFFFFFFFFFFFL
        assert(ts >= before && ts <= after)
      }
    }
  }

  test("uuidv7 codegen incorporates partitionIndex into seed") {
    def nonTimestampBits(s: String): (Long, Long) = {
      val parsed = UUID.fromString(s)
      (parsed.getMostSignificantBits & 0xFFFL, parsed.getLeastSignificantBits)
    }

    val seed = Some(42L)
    withSQLConf(
        SQLConf.CODEGEN_FACTORY_MODE.key -> CodegenObjectFactoryMode.CODEGEN_ONLY.toString) {
      val unsafeProj = UnsafeProjection.create(Seq(UuidV7(seed)))
      unsafeProj.initialize(1)
      val unsafeBits = nonTimestampBits(unsafeProj(EmptyRow).getUTF8String(0).toString)

      val mutableProj = MutableProjection.create(Seq(UuidV7(seed)))
      mutableProj.initialize(1)
      val mutableBits = nonTimestampBits(mutableProj(EmptyRow).getUTF8String(0).toString)

      val interpPart1 = UuidV7(seed)
      interpPart1.initialize(1)
      val interpPart1Bits = nonTimestampBits(interpPart1.eval().toString)

      val interpPart0 = UuidV7(seed)
      interpPart0.initialize(0)
      val interpPart0Bits = nonTimestampBits(interpPart0.eval().toString)

      assert(unsafeBits === interpPart1Bits)
      assert(mutableBits === interpPart1Bits)
      assert(unsafeBits !== interpPart0Bits)
    }
  }

  Seq(0L, 42L, Long.MinValue).foreach { seed =>
    test(s"uuidv7 fresh copies own independent generators for seed $seed") {
      def extractTs(s: String): Long =
        (UUID.fromString(s).getMostSignificantBits >>> 16) & 0xFFFFFFFFFFFFL

      // Runs `body` until all produced pairs share a single millisecond across every step.
      def runInOneMs(body: => Seq[(String, String)]): Seq[(String, String)] = {
        var attempts = 0
        while (attempts < 100) {
          val pairs = body
          val timestamps = pairs.flatMap { case (a, b) => Seq(extractTs(a), extractTs(b)) }
          if (timestamps.nonEmpty && timestamps.forall(_ == timestamps.head)) {
            return pairs
          }
          attempts += 1
        }
        fail("Failed to evaluate paired UuidV7 calls within a single millisecond")
      }

      val original = UuidV7(Some(seed))
      val first = original.freshCopyIfContainsStatefulExpression().asInstanceOf[UuidV7]
      val second = original.freshCopyIfContainsStatefulExpression().asInstanceOf[UuidV7]
      assert(first ne original)
      assert(second ne original)
      assert(first ne second)
      assert(first.randomSeed == original.randomSeed)

      // Evaluate `original` and `second` in lockstep on partition 0, then re-initialize `first`
      // on partition 1 and advance it, and evaluate `original` and `second` again without
      // re-initializing them. Every pair before and after must match.
      val isolationPairs = runInOneMs {
        original.initialize(0)
        first.initialize(0)
        second.initialize(0)
        val beforePairs = (0 until 5).map(_ => (original.eval().toString, second.eval().toString))
        first.initialize(1)
        for (_ <- 0 until 50) first.eval()
        val afterPairs = (0 until 5).map(_ => (original.eval().toString, second.eval().toString))
        beforePairs ++ afterPairs
      }
      isolationPairs.foreach { case (vOrig, vSecond) =>
        assert(vOrig === vSecond)
      }

      // `first` initialized on partition 1 must match an independent partition-1 instance across
      // every step and differ from partition 0's random bits.
      val otherPartition = UuidV7(Some(seed))
      val part1Pairs = runInOneMs {
        first.initialize(1)
        otherPartition.initialize(1)
        (0 until 5).map(_ => (first.eval().toString, otherPartition.eval().toString))
      }
      part1Pairs.foreach { case (vFirst, vOther) =>
        assert(vFirst === vOther)
      }
      assert((UUID.fromString(part1Pairs.head._1).getLeastSignificantBits & 0xFFFFFFFFL) !==
        (UUID.fromString(isolationPairs.head._1).getLeastSignificantBits & 0xFFFFFFFFL))
    }
  }

  test("PrintToStderr") {
    val inputExpr = Literal(1)
    val systemErr = System.err

    val (outputEval, outputCodegen) = try {
      val errorStream = new java.io.ByteArrayOutputStream()
      System.setErr(new PrintStream(errorStream))
      // check without codegen
      checkEvaluationWithoutCodegen(PrintToStderr(inputExpr), 1)
      val outputEval = errorStream.toString
      errorStream.reset()
      // check with codegen
      checkEvaluationWithMutableProjection(PrintToStderr(inputExpr), 1)
      val outputCodegen = errorStream.toString
      (outputEval, outputCodegen)
    } finally {
      System.setErr(systemErr)
    }

    assert(outputCodegen.contains(s"Result of $inputExpr is 1"))
    assert(outputEval.contains(s"Result of $inputExpr is 1"))
  }

  test("Hmac") {
    def bytes(hex: String): Array[Byte] =
      hex.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray

    val key = Literal("key".getBytes("UTF-8"))
    val message = Literal("message".getBytes("UTF-8"))

    // Default algorithm is SHA-256.
    checkEvaluation(
      new Hmac(key, message),
      bytes("6e9ef29b75fffc5b7abae527d58fdadb2fe42e7219011976917343065f58ed4a"))

    // Explicit algorithm.
    checkEvaluation(
      Hmac(key, message, Literal("SHA-1")),
      bytes("2088df74d5f2146b48146caf4965377e9d0be3a4"))

    // Null propagation.
    checkEvaluation(Hmac(Literal.create(null, BinaryType), message, Literal("SHA-256")), null)
    checkEvaluation(Hmac(key, Literal.create(null, BinaryType), Literal("SHA-256")), null)
    checkEvaluation(Hmac(key, message, Literal.create(null, StringType)), null)
  }

  test("Hmac unsupported algorithm") {
    checkErrorInExpression[SparkRuntimeException](
      Hmac(Literal("key".getBytes("UTF-8")), Literal("message".getBytes("UTF-8")),
        Literal("SHA-3")),
      "INVALID_PARAMETER_VALUE.HMAC_ALGORITHM",
      Map(
        "parameter" -> "`algorithm`",
        "functionName" -> "`hmac`",
        "algorithm" -> "'SHA-3'"))
  }
}
