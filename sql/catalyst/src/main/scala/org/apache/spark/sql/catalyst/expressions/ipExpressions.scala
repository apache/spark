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

import org.apache.spark.sql.catalyst.expressions.codegen.{CodegenContext, ExprCode}
import org.apache.spark.sql.errors.QueryExecutionErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.types.StringTypeWithCollation
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String

object Ipv4Utils {

  // Each dot fixes the preceding octet from the left. The last octet always occupies
  // the low byte, so short forms such as a.b.c expand to a.b.0.c.
  def ipv4ToLong(ipv4: String): Option[Long] = {
    if (ipv4 == null) return None
    var address = 0L
    var shift = 24
    var octet = 0
    var start = 0
    var i = 0
    while (i < ipv4.length) {
      val c = ipv4.charAt(i)
      if (c >= '0' && c <= '9') {
        octet = octet * 10 + (c - '0')
        if (octet > 255) return None
      } else if (c == '.' && i > start && shift > 0) {
        address |= octet.toLong << shift
        shift -= 8
        octet = 0
        start = i + 1
      } else {
        return None
      }
      i += 1
    }
    if (i == start) None else Some(address | octet.toLong)
  }

  def longToIpv4(value: Long): Option[String] = {
    if (value < 0 || value > 0xFFFFFFFFL) return None
    val a = (value >> 24) & 0xFF
    val b = (value >> 16) & 0xFF
    val c = (value >> 8) & 0xFF
    val d = value & 0xFF
    Some(s"$a.$b.$c.$d")
  }
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(str) - Converts an IPv4 address string to an unsigned 32-bit value represented as a
    64-bit Long.
    Returns NULL if the input is invalid (non-ANSI mode).
  """,
  arguments = """
    Arguments:
      * str - a string expression containing an IPv4 address in dotted-decimal notation
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('192.168.1.1');
       3232235777
      > SELECT _FUNC_('0.0.0.0');
       0
      > SELECT _FUNC_('255.255.255.255');
       4294967295
      > SELECT _FUNC_('127.1');
       2130706433
  """,
  note = """
    In ANSI mode, an invalid IPv4 address string raises an error.
    Use try_inet_aton to return NULL for invalid inputs instead.
  """,
  since = "4.5.0",
  group = "misc_funcs")
// scalastyle:on line.size.limit
case class InetAton(child: Expression, failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends UnaryExpression with ImplicitCastInputTypes {

  def this(child: Expression) = this(child, SQLConf.get.ansiEnabled)

  override def prettyName: String = "inet_aton"
  override def nullIntolerant: Boolean = true
  override def nullable: Boolean = true
  // Defer ANSI errors for invalid literals to evaluation.
  override def foldable: Boolean = false

  override def inputTypes: Seq[AbstractDataType] =
    Seq(StringTypeWithCollation(supportsTrimCollation = true))
  override def dataType: DataType = LongType

  override protected def nullSafeEval(input: Any): Any = {
    val result = Ipv4Utils.ipv4ToLong(input.asInstanceOf[UTF8String].toString)
    if (result.isDefined) result.get
    else if (failOnError) {
      throw QueryExecutionErrors.invalidIpv4AddressError(input.asInstanceOf[UTF8String])
    } else null
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val utils = Ipv4Utils.getClass.getName.stripSuffix("$")
    val errors = QueryExecutionErrors.getClass.getName.stripSuffix("$")
    val resultVar = ctx.freshName("result")
    nullSafeCodeGen(ctx, ev, input => {
      s"""
        |scala.Option $resultVar = $utils.ipv4ToLong($input.toString());
        |if ($resultVar.isDefined()) {
        |  ${ev.value} = ((java.lang.Long) $resultVar.get()).longValue();
        |} else if ($failOnError) {
        |  throw $errors.invalidIpv4AddressError($input);
        |} else {
        |  ${ev.isNull} = true;
        |}
      """.stripMargin
    })
  }

  override protected def withNewChildInternal(newChild: Expression): InetAton =
    copy(child = newChild, failOnError = failOnError)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(value) - Converts an unsigned 32-bit value represented as a 64-bit Long to an IPv4
    address string in dotted-decimal notation.
    Returns NULL if the value is out of valid IPv4 range (<0 or >4294967295) in non-ANSI mode.
  """,
  arguments = """
    Arguments:
      * value - a long expression representing an unsigned 32-bit IPv4 value
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(3232235777);
       192.168.1.1
      > SELECT _FUNC_(0);
       0.0.0.0
  """,
  note = """
    In ANSI mode, a value outside the valid IPv4 range (0 to 4294967295) raises an error.
  """,
  since = "4.5.0",
  group = "misc_funcs")
// scalastyle:on line.size.limit
case class InetNtoa(child: Expression, failOnError: Boolean = SQLConf.get.ansiEnabled)
  extends UnaryExpression
  with ImplicitCastInputTypes
  with DefaultStringProducingExpression {

  def this(child: Expression) = this(child, SQLConf.get.ansiEnabled)

  override def prettyName: String = "inet_ntoa"
  override def nullIntolerant: Boolean = true
  override def nullable: Boolean = true
  override def foldable: Boolean = false

  override def inputTypes: Seq[AbstractDataType] = Seq(LongType)

  override protected def nullSafeEval(input: Any): Any = {
    val result = Ipv4Utils.longToIpv4(input.asInstanceOf[Long])
    if (result.isDefined) UTF8String.fromString(result.get)
    else if (failOnError) {
      throw QueryExecutionErrors.invalidIpv4LongError(input.asInstanceOf[Long])
    } else null
  }

  override protected def doGenCode(ctx: CodegenContext, ev: ExprCode): ExprCode = {
    val utils = Ipv4Utils.getClass.getName.stripSuffix("$")
    val errors = QueryExecutionErrors.getClass.getName.stripSuffix("$")
    val resultVar = ctx.freshName("result")
    nullSafeCodeGen(ctx, ev, input => {
      s"""
        |scala.Option $resultVar = $utils.longToIpv4($input);
        |if ($resultVar.isDefined()) {
        |  ${ev.value} = UTF8String.fromString((String) $resultVar.get());
        |} else if ($failOnError) {
        |  throw $errors.invalidIpv4LongError($input);
        |} else {
        |  ${ev.isNull} = true;
        |}
      """.stripMargin
    })
  }

  override protected def withNewChildInternal(newChild: Expression): InetNtoa =
    copy(child = newChild, failOnError = failOnError)
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(str) - This is a special version of `inet_aton` that performs the same operation, but
    returns NULL instead of raising an error if the input is not a valid IPv4 address.
  """,
  arguments = """
    Arguments:
      * str - a string expression containing a potential IPv4 address
  """,
  examples = """
    Examples:
      > SELECT _FUNC_('192.168.1.1');
       3232235777
      > SELECT _FUNC_('invalid');
       NULL
  """,
  since = "4.5.0",
  group = "misc_funcs")
// scalastyle:on line.size.limit
case class TryInetAton(expr: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  def this(expr: Expression) = this(expr, InetAton(expr, false))

  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(replacement = newChild)

  override def parameters: Seq[Expression] = Seq(expr)

  override def prettyName: String = "try_inet_aton"
}

// scalastyle:off line.size.limit
@ExpressionDescription(
  usage = """
    _FUNC_(value) - This is a special version of `inet_ntoa` that performs the same operation, but
    returns NULL instead of raising an error if the value is outside the valid IPv4 range.
  """,
  arguments = """
    Arguments:
      * value - a long expression representing a potential unsigned IPv4 value
  """,
  examples = """
    Examples:
      > SELECT _FUNC_(3232235777);
       192.168.1.1
      > SELECT _FUNC_(-1);
       NULL
  """,
  since = "4.5.0",
  group = "misc_funcs")
// scalastyle:on line.size.limit
case class TryInetNtoa(expr: Expression, replacement: Expression)
  extends RuntimeReplaceable with InheritAnalysisRules {

  def this(expr: Expression) = this(expr, InetNtoa(expr, false))

  override protected def withNewChildInternal(newChild: Expression): Expression =
    copy(replacement = newChild)

  override def parameters: Seq[Expression] = Seq(expr)

  override def prettyName: String = "try_inet_ntoa"
}
