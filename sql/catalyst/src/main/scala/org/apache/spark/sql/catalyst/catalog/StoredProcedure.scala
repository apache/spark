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

package org.apache.spark.sql.catalyst.catalog

import java.util.Date

import org.apache.spark.SparkException
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.catalog.UserDefinedFunction.{mapper, propertiesToFunctionResources, INDEX_LENGTH}
import org.apache.spark.sql.connector.catalog.procedures.{Procedure, ProcedureParameter}
import org.apache.spark.sql.connector.catalog.procedures.ProcedureParameter.Mode
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, StructField, StructType}

/** A SQL stored procedure definition. */
trait StoredProcedure extends Procedure {
  def ident: FunctionIdentifier
  def inputParam: Option[StructType]
  def codeLiteral: String
  def comment: Option[String]
  def deterministic: Option[Boolean]
  def properties: Map[String, String]
  def owner: Option[String]
  def createTimeMs: Long
  /** The OUT and INOUT parameters, which are the values a call writes back to its caller. */
  def returnType: StructType = StructType(inputParam.toSeq.flatMap(_.fields).filter {
    field => ArgMode.extract(field) != InMode
  })
  def copyWithNewName(name: FunctionIdentifier): StoredProcedure

  override def name(): String = ident.toString
  def language: RoutineLanguage = LanguageSQL
  def getCreateTime: Date = new Date(createTimeMs)
  def getSQLConfigs: Map[String, String] = UserDefinedFunction.propertiesToSQLConfigs(properties)
  def toCatalogFunction: CatalogFunction = StoredProcedure.toCatalogFunction(this)

  def inputParameters: Seq[ProcedureParameter] = inputParam.toSeq.flatMap(_.fields).map { field =>
    val StoredProcedureArg(name, dataType, _, mode, default, comment) = field
    if (mode.exists(_ != Mode.IN)) {
      throw new AnalysisException(
        errorClass = "SQL_PROCEDURE_UNSUPPORTED_PARAMETER_MODE",
        messageParameters = Map("parameterName" -> name, "mode" -> mode.get.toString))
    }
    val builder = ProcedureParameter.in(name, dataType)
    default.foreach(builder.defaultValue)
    comment.foreach(builder.comment)
    builder.build()
  }
}

/** The catalog representation of a SQL procedure; execution is supplied by the SQL layer. */
case class StoredProcedureDefinition(
    ident: FunctionIdentifier,
    inputParam: Option[StructType],
    codeLiteral: String,
    comment: Option[String],
    deterministic: Option[Boolean],
    properties: Map[String, String],
    owner: Option[String] = None,
    createTimeMs: Long = System.currentTimeMillis) extends StoredProcedure {

  override def copyWithNewName(name: FunctionIdentifier): StoredProcedureDefinition =
    copy(ident = name)

}

object StoredProcedure {
  val CLASS_NAME = "sqlProcedure."

  /**
   * Whether a stored function record is a SQL procedure. While SQL stored procedures are off,
   * which is the default, the class name is not special: function commands treat a record with
   * this class name like any other function, as before this class name was reserved.
   */
  def isSQLProcedure(className: String): Boolean =
    className == CLASS_NAME && SQLConf.get.getConf(SQLConf.SQL_STORED_PROCEDURE_ENABLED)

  def toCatalogFunction(procedure: StoredProcedure): CatalogFunction = {
    val props = Map(
      "body" -> procedure.codeLiteral,
      "createTime" -> procedure.createTimeMs.toString,
      "properties" -> mapper.writeValueAsString(procedure.properties)) ++
      procedure.inputParam.map(p => "inputParam" -> p.json) ++
      procedure.comment.map("comment" -> _) ++
      procedure.deterministic.map(d => "deterministic" -> d.toString) ++
      procedure.owner.map("owner" -> _)
    CatalogFunction(procedure.ident, CLASS_NAME,
      propertiesToFunctionResources(props, procedure.ident))
  }

  def fromCatalogFunction(function: CatalogFunction): StoredProcedureDefinition = {
    try {
      require(function.className == CLASS_NAME)
      val parts = function.resources.collect { case FunctionResource(FileResource, uri) =>
        uri.substring(0, INDEX_LENGTH).toInt -> uri.substring(INDEX_LENGTH)
      }
      val sorted = parts.sortBy(_._1)
      require(parts.size == function.resources.size && sorted.nonEmpty &&
        sorted.map(_._1) == sorted.indices)
      val props = mapper.readValue(sorted.map(_._2).mkString, classOf[Map[String, String]])
      val inputParam = props.get("inputParam").map { json =>
        DataType.fromJson(json).asInstanceOf[StructType]
      }
      StoredProcedureDefinition(function.identifier, inputParam, props("body"),
        props.get("comment"), props.get("deterministic").map(_.toBoolean),
        mapper.readValue(props("properties"), classOf[Map[String, String]]),
        props.get("owner"), props("createTime").toLong)
    } catch {
      case e: Exception =>
        throw new AnalysisException(
          errorClass = "CORRUPTED_CATALOG_PROCEDURE",
          messageParameters = Map("identifier" -> s"${function.identifier}"), cause = Some(e))
    }
  }
}

object StoredProcedureArg {
  val MODE = "mode"
  val DEFAULT = "default"
  val COMMENT = "comment"

  def unapply(field: StructField):
      Option[(String, DataType, Boolean, Option[Mode], Option[String], Option[String])] = {
    val mode = if (field.metadata.contains(MODE)) {
      Some(ArgMode.parse(field.metadata.getString(MODE)).toV2)
    } else {
      None
    }
    val default = if (field.metadata.contains(DEFAULT)) {
      Some(field.metadata.getString(DEFAULT))
    } else {
      None
    }
    val comment = if (field.metadata.contains(COMMENT)) {
      Some(field.metadata.getString(COMMENT))
    } else {
      None
    }
    Some((field.name, field.dataType, field.nullable, mode, default, comment))
  }
}

trait ArgMode {
  def name: String
  def toV2: Mode
}

object ArgMode {
  def parse(name: String): ArgMode = {
    if (name.equalsIgnoreCase(InMode.name)) {
      InMode
    } else if (name.equalsIgnoreCase(OutMode.name)) {
      OutMode
    } else if (name.equalsIgnoreCase(InOutMode.name)) {
      InOutMode
    } else {
      throw SparkException.internalError(s"Unsupported procedure param mode: $name")
    }
  }

  def extract(field: StructField): ArgMode = {
    if (field.metadata.contains(StoredProcedureArg.MODE)) {
      parse(field.metadata.getString(StoredProcedureArg.MODE))
    } else {
      InMode
    }
  }
}

case object InMode extends ArgMode {
  override def name: String = "IN"
  override def toV2: Mode = Mode.IN
}

case object OutMode extends ArgMode {
  override def name: String = "OUT"
  override def toV2: Mode = Mode.OUT
}

case object InOutMode extends ArgMode {
  override def name: String = "INOUT"
  override def toV2: Mode = Mode.INOUT
}
