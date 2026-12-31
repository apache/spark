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
package org.apache.spark.sql.catalyst.types

import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Cast, Literal}
import org.apache.spark.sql.catalyst.util.CollationFactory
import org.apache.spark.sql.catalyst.util.TypeUtils.toSQLId
import org.apache.spark.sql.connector.catalog.CatalogV2Util
import org.apache.spark.sql.connector.catalog.Column
import org.apache.spark.sql.errors.QueryCompilationErrors
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.internal.SQLConf.StoreAssignmentPolicy
import org.apache.spark.sql.internal.SQLConf.StoreAssignmentPolicy.{ANSI, STRICT}
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig.AnsiStoreAssignmentCastCheck
import org.apache.spark.sql.internal.connector.SchemaAlignmentConfig.AnsiStoreAssignmentCastCheck.{ANALYSIS, RUNTIME}
import org.apache.spark.sql.types._
import org.apache.spark.sql.types.DecimalType.{forType, fromDecimal}

object DataTypeUtils {
  /**
   * Check if `this` and `other` are the same data type when ignoring nullability
   * (`StructField.nullable`, `ArrayType.containsNull`, and `MapType.valueContainsNull`).
   */
  def sameType(left: DataType, right: DataType): Boolean = left.sameType(right)

  /**
   * Like [[sameType]], but also ignores the nullability of OBJECT attributes. `sameType` compares
   * it because assignments rely on that.
   */
  def sameTypeAsNullable(left: DataType, right: DataType): Boolean = {
    val ignoreCase = !SQLConf.get.caseSensitiveAnalysis
    equalsAsNullable(left, right, (l, r) => if (ignoreCase) l.equalsIgnoreCase(r) else l == r)
  }

  /**
   * Like [[DataType.equalsStructurally]] without nullability, but also ignores the nullability of
   * OBJECT attributes.
   */
  def equalsStructurallyAsNullable(left: DataType, right: DataType): Boolean =
    equalsAsNullable(left, right, (_, _) => true)

  /**
   * Like [[equalsIgnoreNullability]], but also ignores the nullability of OBJECT attributes.
   */
  def equalsIgnoreAllNullability(left: DataType, right: DataType): Boolean =
    equalsAsNullable(left, right, _ == _)

  /**
   * Returns `dataType` with the metadata of the fields of `like`, which must have the same
   * structure. Fields are matched by position.
   */
  def withFieldMetadataOf(dataType: DataType, like: DataType): DataType = {
    def withMetadata(fields: Array[StructField], likeFields: Array[StructField]) =
      fields.zip(likeFields).map { case (field, likeField) =>
        field.copy(
          dataType = withFieldMetadataOf(field.dataType, likeField.dataType),
          metadata = likeField.metadata)
      }

    (dataType, like) match {
      case (StructType(fields), StructType(likeFields)) =>
        StructType(withMetadata(fields, likeFields))
      case (obj: SqlObjectType, likeObj: SqlObjectType) =>
        SqlObjectType(withMetadata(obj.fields, likeObj.fields))
      case (ArrayType(elementType, containsNull), ArrayType(likeElementType, _)) =>
        ArrayType(withFieldMetadataOf(elementType, likeElementType), containsNull)
      case (MapType(keyType, valueType, containsNull), MapType(likeKeyType, likeValueType, _)) =>
        MapType(
          withFieldMetadataOf(keyType, likeKeyType),
          withFieldMetadataOf(valueType, likeValueType),
          containsNull)
      case _ => dataType
    }
  }

  /**
   * Returns `dataType` with every OBJECT in it, at any depth, replaced by a STRUCT of the same
   * fields. Values of both types have the same layout.
   */
  def objectsAsStructs(dataType: DataType): DataType = {
    if (dataType.existsRecursively(_.isInstanceOf[SqlObjectType])) {
      dataType.transformRecursively {
        case SqlObjectType(fields) =>
          StructType(fields.map(f => f.copy(dataType = objectsAsStructs(f.dataType))))
      }
    } else {
      dataType
    }
  }

  /**
   * Whether the types are equal except for nullability and field metadata. `sameName` compares the
   * field names of STRUCTs. In an OBJECT, all names must be equal, as for
   * [[DataType.equalsIgnoreFieldMetadata]].
   */
  private def equalsAsNullable(
      left: DataType,
      right: DataType,
      sameName: (String, String) => Boolean): Boolean = {
    def sameFields(
        l: Array[StructField],
        r: Array[StructField],
        sameName: (String, String) => Boolean): Boolean =
      l.length == r.length && l.indices.forall { i =>
        sameName(l(i).name, r(i).name) && equalsAsNullable(l(i).dataType, r(i).dataType, sameName)
      }
    (left, right) match {
      case (ArrayType(l, _), ArrayType(r, _)) => equalsAsNullable(l, r, sameName)
      case (MapType(lKey, lValue, _), MapType(rKey, rValue, _)) =>
        equalsAsNullable(lKey, rKey, sameName) && equalsAsNullable(lValue, rValue, sameName)
      case (StructType(l), StructType(r)) => sameFields(l, r, sameName)
      case (SqlObjectType(l), SqlObjectType(r)) => sameFields(l, r, _ == _)
      case _ => left == right
    }
  }

  /**
   * Compares two types, ignoring nullability of ArrayType, MapType, StructType.
   */
  def equalsIgnoreNullability(left: DataType, right: DataType): Boolean = {
    DataType.equalsIgnoreNullability(left, right)
  }

  /**
   * Compares two types, ignoring nullability of ArrayType, MapType, StructType, and ignoring case
   * sensitivity of field names in StructType.
   */
  def equalsIgnoreCaseAndNullability(from: DataType, to: DataType): Boolean = {
    DataType.equalsIgnoreCaseAndNullability(from, to)
  }

  /**
   * Compares two types, ignoring nullability of ArrayType, MapType, StructType, ignoring case
   * sensitivity of field names in StructType as well as differences in collation for String types.
   */
  def equalsIgnoreCaseNullabilityAndCollation(from: DataType, to: DataType): Boolean = {
    (from, to) match {
      case (ArrayType(fromElement, _), ArrayType(toElement, _)) =>
        equalsIgnoreCaseNullabilityAndCollation(fromElement, toElement)

      case (MapType(fromKey, fromValue, _), MapType(toKey, toValue, _)) =>
        equalsIgnoreCaseNullabilityAndCollation(fromKey, toKey) &&
          equalsIgnoreCaseNullabilityAndCollation(fromValue, toValue)

      case (StructType(fromFields), StructType(toFields)) =>
        fromFields.length == toFields.length &&
          fromFields.zip(toFields).forall { case (l, r) =>
            l.name.equalsIgnoreCase(r.name) &&
              equalsIgnoreCaseNullabilityAndCollation(l.dataType, r.dataType)
          }

      case (_: StringType, _: StringType) => true
      case (fromDataType, toDataType) => fromDataType == toDataType
    }
  }

  private val SparkGeneratedName = """col\d+""".r
  private def isSparkGeneratedName(name: String): Boolean = name match {
    case SparkGeneratedName(_*) => true
    case _ => false
  }

  /**
   * Checks that the fields of every STRUCT inside an OBJECT have the names that `read` declares, as
   * [[canWrite]] does for a write that matches columns by name. The LEGACY store assignment policy
   * does not call [[canWrite]], and the cast of an OBJECT converts such a STRUCT by position.
   * No types are compared. The names of the OBJECT attributes are left to the assignment cast.
   */
  def checkStructNamesInObjects(
      tableName: String,
      write: DataType,
      read: DataType,
      resolver: Resolver,
      context: String,
      inObject: Boolean = false): Unit = {
    def check(w: DataType, r: DataType, name: String, inObject: Boolean): Unit =
      checkStructNamesInObjects(tableName, w, r, resolver, s"$context.$name", inObject)

    (write, read) match {
      case (ArrayType(w, _), ArrayType(r, _)) => check(w, r, "element", inObject)
      case (MapType(wKey, wValue, _), MapType(rKey, rValue, _)) =>
        check(wKey, rKey, "key", inObject)
        check(wValue, rValue, "value", inObject)
      case (SqlObjectType(writeFields), SqlObjectType(readFields)) =>
        writeFields.zip(readFields).foreach { case (w, r) =>
          check(w.dataType, r.dataType, r.name, inObject = true)
        }
      case (StructType(writeFields), StructType(readFields)) =>
        writeFields.zip(readFields).zipWithIndex.foreach { case ((w, r), i) =>
          if (inObject && !resolver(w.name, r.name) && !isSparkGeneratedName(w.name)) {
            throw QueryCompilationErrors.incompatibleDataToTableUnexpectedColumnNameError(
              tableName, context, i, r.name, w.name)
          }
          check(w.dataType, r.dataType, r.name, inObject)
        }
      case _ =>
    }
  }

  /**
   * Returns true if the write data type can be read using the read data type.
   *
   * The write type is compatible with the read type if:
   * - Both types are arrays, the array element types are compatible, and element nullability is
   *   compatible (read allows nulls or write does not contain nulls).
   * - Both types are maps and the map key and value types are compatible, and value nullability
   *   is compatible  (read allows nulls or write does not contain nulls).
   * - Both types are structs and have the same number of fields. The type and nullability of each
   *   field from read/write is compatible. If byName is true, the name of each field from
   *   read/write needs to be the same.
   * - It is user defined type and its underlying sql type is same as the read type, or the read
   *   type is user defined type and its underlying sql type is same as the write type.
   * - Both types are atomic and the write type can be safely cast to the read type.
   *
   * Extra fields in write-side structs are not allowed to avoid accidentally writing data that
   * the read schema will not read, and to ensure map key equality is not changed when data is read.
   *
   * @param write a write-side data type to validate against the read type
   * @param read a read-side data type
   * @return true if data written with the write type can be read using the read type
   */
  def canWrite(
      tableName: String,
      write: DataType,
      read: DataType,
      byName: Boolean,
      resolver: Resolver,
      context: String,
      storeAssignmentPolicy: StoreAssignmentPolicy.Value,
      addError: String => Unit,
      ansiStoreAssignmentCastCheck: AnsiStoreAssignmentCastCheck =
        AnsiStoreAssignmentCastCheck.DEFAULT): Boolean = {
    (write, read) match {
      case (wArr: ArrayType, rArr: ArrayType) =>
        // run compatibility check first to produce all error messages
        val typesCompatible = canWrite(
          tableName, wArr.elementType, rArr.elementType, byName, resolver, context + ".element",
          storeAssignmentPolicy, addError, ansiStoreAssignmentCastCheck)

        if (wArr.containsNull && !rArr.containsNull) {
          throw QueryCompilationErrors.incompatibleDataToTableNullableArrayElementsError(
            tableName, context
          )
        } else {
          typesCompatible
        }

      case (wMap: MapType, rMap: MapType) =>
        // map keys cannot include data fields not in the read schema without changing equality when
        // read. map keys can be missing fields as long as they are nullable in the read schema.

        // run compatibility check first to produce all error messages
        val keyCompatible = canWrite(
          tableName, wMap.keyType, rMap.keyType, byName, resolver, context + ".key",
          storeAssignmentPolicy, addError, ansiStoreAssignmentCastCheck)
        val valueCompatible = canWrite(
          tableName, wMap.valueType, rMap.valueType, byName, resolver, context + ".value",
          storeAssignmentPolicy, addError, ansiStoreAssignmentCastCheck)

        if (wMap.valueContainsNull && !rMap.valueContainsNull) {
          throw QueryCompilationErrors.incompatibleDataToTableNullableMapValuesError(
            tableName, context
          )
        } else {
          keyCompatible && valueCompatible
        }

      // The attribute names of an OBJECT are checked also when the columns are matched by position.
      case (SqlObjectType(writeFields), SqlObjectType(readFields)) =>
        writeFields.zip(readFields).zipWithIndex.foreach { case ((wField, rField), i) =>
          if (!resolver(wField.name, rField.name)) {
            throw QueryCompilationErrors.incompatibleDataToTableUnexpectedColumnNameError(
              tableName, context, i, rField.name, wField.name)
          }
        }
        canWrite(
          tableName, StructType(writeFields), StructType(readFields), byName, resolver, context,
          storeAssignmentPolicy, addError, ansiStoreAssignmentCastCheck)

      case (StructType(writeFields), StructType(readFields)) =>
        var fieldCompatible = true
        readFields.zip(writeFields).zipWithIndex.foreach {
          case ((rField, wField), i) =>
            val nameMatch = resolver(wField.name, rField.name) || isSparkGeneratedName(wField.name)
            val fieldContext = s"$context.${rField.name}"
            val typesCompatible = canWrite(
              tableName, wField.dataType, rField.dataType, byName, resolver, fieldContext,
              storeAssignmentPolicy, addError, ansiStoreAssignmentCastCheck)

            if (byName && !nameMatch) {
              throw QueryCompilationErrors.incompatibleDataToTableUnexpectedColumnNameError(
                tableName, context, i, rField.name, wField.name)
            } else if (!rField.nullable && wField.nullable) {
              throw QueryCompilationErrors.incompatibleDataToTableNullableColumnError(
                tableName, fieldContext)
            } else if (!typesCompatible) {
              // errors are added in the recursive call to canWrite above
              fieldCompatible = false
            }
        }

        if (readFields.length > writeFields.length) {
          val missingFieldsStr = readFields.takeRight(readFields.length - writeFields.length)
            .map(f => s"${toSQLId(f.name)}").mkString(", ")
          if (missingFieldsStr.nonEmpty) {
            throw QueryCompilationErrors.incompatibleDataToTableStructMissingFieldsError(
              tableName, context, missingFieldsStr)
          }

        } else if (writeFields.length > readFields.length) {
          val extraFieldsStr = writeFields.takeRight(writeFields.length - readFields.length)
            .map(f => s"${toSQLId(f.name)}").mkString(", ")
          throw QueryCompilationErrors.incompatibleDataToTableExtraStructFieldsError(
            tableName, context, extraFieldsStr
          )
        }

        fieldCompatible

      case (w: AtomicType, r: AtomicType) if storeAssignmentPolicy == STRICT =>
        if (!Cast.canUpCast(w, r)) {
          throw QueryCompilationErrors.incompatibleDataToTableCannotSafelyCastError(
            tableName, context, w.catalogString, r.catalogString
          )
        } else {
          true
        }

      case (_: NullType, _) if storeAssignmentPolicy == ANSI => true

      case (w: AtomicType, r: AtomicType)
          if storeAssignmentPolicy == ANSI && ansiStoreAssignmentCastCheck == ANALYSIS =>
        if (!Cast.canANSIStoreAssign(w, r)) {
          throw QueryCompilationErrors.incompatibleDataToTableCannotSafelyCastError(
            tableName, context, w.catalogString, r.catalogString
          )
        } else {
          true
        }

      case (w, r) if DataTypeUtils.sameType(w, r) && !w.isInstanceOf[NullType] =>
        true

      // A FILE of any mode is stored as a FILE EXTERNAL: the file is external to the table that
      // stores it, and the value does not change.
      case (_: FileType, FileType(FileTypeMode.EXTERNAL)) =>
        true

      // If write-side data type is a user-defined type, check with its underlying data type.
      case (w, r) if w.isInstanceOf[UserDefinedType[_]] && !r.isInstanceOf[UserDefinedType[_]] =>
        canWrite(tableName, w.asInstanceOf[UserDefinedType[_]].sqlType, r, byName, resolver,
          context, storeAssignmentPolicy, addError, ansiStoreAssignmentCastCheck)

      // If read-side data type is a user-defined type, check with its underlying data type.
      case (w, r) if r.isInstanceOf[UserDefinedType[_]] && !w.isInstanceOf[UserDefinedType[_]] =>
        canWrite(tableName, w, r.asInstanceOf[UserDefinedType[_]].sqlType, byName, resolver,
          context, storeAssignmentPolicy, addError, ansiStoreAssignmentCastCheck)

      // RUNTIME defers to the inserted ANSI cast, which fails on malformed or overflowing
      // values at runtime. Clearly invalid conversion are still rejected either in an earlier
      // branch of this match clause, or in checkAnalysis.
      case (w, r) if storeAssignmentPolicy == ANSI && ansiStoreAssignmentCastCheck == RUNTIME =>
        (w, r) match {
          // Some casts that pass checkAnalysis don't behave correctly at runtime. Keep rejecting
          // them for now:
          // - Long/decimal -> timestamp can silently overflow.
          // - Variant -> complex types doesn't enforce nested field non-nullability.
          case (LongType | _: DecimalType, TimestampType) |
               (VariantType, StructLike(_) | _: ArrayType | _: MapType) =>
            throw QueryCompilationErrors.incompatibleDataToTableCannotSafelyCastError(
              tableName, context, w.catalogString, r.catalogString)
          // - Building a variant from TIME or nanosecond timestamps isn't supported, whether the
          //   value is top-level or nested in an array.
          case (_, VariantType) if w.existsRecursively(
              t => t.isInstanceOf[TimeType] || t.isInstanceOf[AnyTimestampNanoType]) =>
            throw QueryCompilationErrors.incompatibleDataToTableCannotSafelyCastError(
              tableName, context, w.catalogString, r.catalogString)
          case _ => true
        }
      case (w, r) =>
        throw QueryCompilationErrors.incompatibleDataToTableCannotSafelyCastError(
          tableName, context, w.catalogString, r.catalogString
        )
    }
  }

  /**
   * Convert a StructField to a AttributeReference.
   */
  def toAttribute(field: StructField): AttributeReference =
    AttributeReference(field.name, field.dataType, field.nullable, field.metadata)()

  /**
   * Convert a [[StructType]] into a Seq of [[AttributeReference]].
   */
  def toAttributes(schema: StructType): Seq[AttributeReference] = {
    schema.map(toAttribute)
  }

  def toAttributes(columns: Array[Column]): Seq[AttributeReference] = {
    toAttributes(CatalogV2Util.v2ColumnsToStructType(CatalogV2Util.restoreObjectTypes(columns)))
  }

  def fromAttributes(attributes: Seq[Attribute]): StructType =
    StructType(attributes.map(a => StructField(a.name, a.dataType, a.nullable, a.metadata)))

  /**
   * Convert a literal to a DecimalType.
   */
  def fromLiteral(literal: Literal): DecimalType = literal.value match {
    case v: Short => fromDecimal(Decimal(BigDecimal(v)))
    case v: Int => fromDecimal(Decimal(BigDecimal(v)))
    case v: Long => fromDecimal(Decimal(BigDecimal(v)))
    case _ => forType(literal.dataType)
  }

  /**
   * Returns true if the two StringTypes have the same base type, i.e., both are [[CharType]],
   * both are [[VarcharType]], or both are plain [[StringType]].
   */
  def areSameBaseType(s1: StringType, s2: StringType): Boolean = {
    (s1.constraint, s2.constraint) match {
      case (NoConstraint, NoConstraint) => true
      case (FixedLength(_), FixedLength(_)) => true
      case (MaxLength(_), MaxLength(_)) => true
      case _ => false
    }
  }

  /**
   * Replace STRING/CHAR/VARCHAR (including nested ones) without explicit collation with the new
   * type with the given collation.
   */
  def replaceDefaultStringCharAndVarcharTypes(
      dataType: DataType, collation: String): DataType = {
    // Should replace STRING/CHAR(10)/VARCHAR(10) with the new type.
    // Should not replace STRING COLLATE UTF8_BINARY/CHAR(10) COLLATE UTF8_BINARY/
    // VARCHAR(10) COLLATE UTF8_BINARY, as that is explicit collation.
    dataType.transformRecursively {
      case currentType: CharType if isDefaultStringCharOrVarcharType(currentType) =>
        CharType(currentType.length, collation)
      case currentType: VarcharType if isDefaultStringCharOrVarcharType(currentType) =>
        VarcharType(currentType.length, collation)
      case currentType: StringType if isDefaultStringCharOrVarcharType(currentType) =>
        StringType(collation)
    }
  }

  /**
   * Returns true if the given data type is STRING/CHAR/VARCHAR without explicit collation.
   * Even `STRING COLLATE UTF8_BINARY` is considered as with explicit collation.
   */
  def isDefaultStringCharOrVarcharType(dataType: DataType): Boolean = {
    dataType match {
      case charType: CharType => charType.collation.isEmpty
      case varcharType: VarcharType => varcharType.collation.isEmpty
      case st: StringType => st.eq(StringType)
      case _ => false
    }
  }

  /**
   * Returns true if the given data type contains any STRING/CHAR/VARCHAR with explicit collation
   * (including explicit `UTF8_BINARY`), recursively checking nested types.
   */
  def hasNonDefaultStringCharOrVarcharType(dataType: DataType): Boolean = {
    dataType.existsRecursively {
      case st: StringType => !isDefaultStringCharOrVarcharType(st)
      case _ => false
    }
  }

  /**
   * Recursively replaces all STRING, CHAR and VARCHAR types that do not have an explicit collation
   * with the same type but with explicit `UTF8_BINARY` collation.
   *
   * Used for cases like `SHOW CREATE TABLE`, where we want to show the exact collation of the
   * columns, because the default collation of the table may change the type of the column.
   */
  def replaceNonCollatedTypesWithExplicitUTF8Binary(dataType: DataType): DataType = {
    dataType.transformRecursively {
      case charType: CharType if isDefaultStringCharOrVarcharType(charType) =>
        CharType(charType.length, CollationFactory.UTF8_BINARY_COLLATION_ID)
      case varcharType: VarcharType if isDefaultStringCharOrVarcharType(varcharType) =>
        VarcharType(varcharType.length, CollationFactory.UTF8_BINARY_COLLATION_ID)
      case stringType: StringType if isDefaultStringCharOrVarcharType(stringType) =>
        StringType(CollationFactory.UTF8_BINARY_COLLATION_ID)
    }
  }
}
