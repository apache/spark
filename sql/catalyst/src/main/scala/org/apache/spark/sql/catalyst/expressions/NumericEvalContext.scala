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

import scala.util.hashing.MurmurHash3

import org.apache.spark.sql.internal.SQLConf

/**
 * Encapsulates the evaluation context for expressions, capturing SQL configuration
 * state at expression construction time.
 *
 * This context must be stored as part of the expression's state to ensure deterministic
 * evaluation. Without it, copying an expression or evaluating it in a different context
 * (e.g., inside a view) could produce different results due to changed SQL configuration
 * values.
 *
 * @param evalMode                  The error handling mode (LEGACY, ANSI, or TRY) that determines
 *                                  overflow behavior and exception handling for operations like
 *                                  arithmetic and casts.
 * @param allowDecimalPrecisionLoss Whether decimal operations are allowed to lose precision
 *                                  when the result type cannot represent the full precision.
 *                                  Corresponds to
 *                                  spark.sql.decimalOperations.allowPrecisionLoss.
 * @param reassociateInexactArithmetic Whether canonicalization re-associates chains of FLOAT,
 *                                  DOUBLE and capped DECIMAL addition or multiplication.
 *                                  Corresponds to
 *                                  spark.sql.legacy.canonicalization.reassociateInexactArithmetic.
 *                                  It does not affect the evaluation and is not a part of the
 *                                  equality: only `Add` and `Multiply` compare it.
 */
case class NumericEvalContext private(
    evalMode: EvalMode.Value,
    allowDecimalPrecisionLoss: Boolean,
    reassociateInexactArithmetic: Boolean
) {
  def withReassociateInexactArithmetic(reassociate: Boolean): NumericEvalContext =
    if (reassociate == reassociateInexactArithmetic) {
      this
    } else {
      new NumericEvalContext(evalMode, allowDecimalPrecisionLoss, reassociate)
    }

  override def equals(other: Any): Boolean = other match {
    case that: NumericEvalContext =>
      evalMode == that.evalMode && allowDecimalPrecisionLoss == that.allowDecimalPrecisionLoss
    case _ => false
  }

  // The same hash as before `reassociateInexactArithmetic` was added. The hashes of the operands
  // order them in the canonical form of every commutative operator, and the order can decide the
  // result type of an exact decimal chain, and so whether it re-associates.
  override def hashCode(): Int = {
    val prefixHash = MurmurHash3.mix(MurmurHash3.productSeed, productPrefix.hashCode)
    val evalModeHash = MurmurHash3.mix(prefixHash, evalMode.##)
    MurmurHash3.finalizeHash(MurmurHash3.mix(evalModeHash, allowDecimalPrecisionLoss.##), 2)
  }
}

case object NumericEvalContext {

  def apply(
      evalMode: EvalMode.Value,
      allowDecimalPrecisionLoss: Boolean = SQLConf.get.decimalOperationsAllowPrecisionLoss,
      reassociateInexactArithmetic: Boolean =
        SQLConf.get.getConf(SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC)
  ): NumericEvalContext = {
    new NumericEvalContext(evalMode, allowDecimalPrecisionLoss, reassociateInexactArithmetic)
  }

  def fromSQLConf(conf: SQLConf): NumericEvalContext = {
    NumericEvalContext(
      EvalMode.fromSQLConf(conf),
      conf.decimalOperationsAllowPrecisionLoss,
      conf.getConf(SQLConf.LEGACY_REASSOCIATE_INEXACT_ARITHMETIC))
  }
}
