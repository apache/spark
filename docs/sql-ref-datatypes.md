---
layout: global
title: Data Types
license: |
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at
 
     http://www.apache.org/licenses/LICENSE-2.0
 
  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
---

### Supported Data Types

Spark SQL and DataFrames support the following data types:

* Numeric types
  - `ByteType`: Represents 1-byte signed integer numbers.
  The range of numbers is from `-128` to `127`.
  - `ShortType`: Represents 2-byte signed integer numbers.
  The range of numbers is from `-32768` to `32767`.
  - `IntegerType`: Represents 4-byte signed integer numbers.
  The range of numbers is from `-2147483648` to `2147483647`.
  - `LongType`: Represents 8-byte signed integer numbers.
  The range of numbers is from `-9223372036854775808` to `9223372036854775807`.
  - `FloatType`: Represents 4-byte single-precision floating point numbers.
  - `DoubleType`: Represents 8-byte double-precision floating point numbers.
  - `DecimalType`: Represents arbitrary-precision signed decimal numbers. Backed internally by `java.math.BigDecimal`. A `BigDecimal` consists of an arbitrary precision integer unscaled value and a 32-bit integer scale.
* String type
  - `StringType`: Represents character string values.
  - `VarcharType(length)`: A length-limited overlay on `StringType` used in table schemas.
    Inserts fail with `EXCEED_LIMIT_LENGTH` if non-space content exceeds `length`; excess
    trailing spaces are trimmed. By default this type is not first-class: analyzed plans and
    DataFrame schemas rewrite it to `STRING` (with type metadata on table columns). `CAST` to
    `VARCHAR` is treated as `CAST` to `STRING`. Function schemas, `createDataFrame`, and
    `read.schema` raise `UNSUPPORTED_CHAR_OR_VARCHAR_AS_STRING`.
  - `CharType(length)`: A fixed-length overlay on `VarcharType(length)`. With
    `spark.sql.readSideCharPadding` (default `true`), reads pad values to `length` characters.
    Comparisons of CHAR columns pad the shorter operand to the longer length.

  Preview: set `spark.sql.charVarchar.standardSemantics.enabled` to `true` to treat `CHAR`,
  `VARCHAR`, and `STRING` as a first-class type family (`CHAR -> VARCHAR -> STRING`) in schemas
  and query plans. This is a preview feature and may change in future releases. Enable it with
  `SET spark.sql.charVarchar.standardSemantics.enabled=true;` before relying on CAST targets,
  least-common-type, function schemas, or Dataset APIs that keep CHAR/VARCHAR. See
  [Character String Types](sql-ref-character-string-types.html).
* Binary type
  - `BinaryType`: Represents byte sequence values.
* UUID type
  - `UuidType` represents a 128-bit universally unique identifier.
    The [UUID preview](#uuid-type) is disabled by default.
* Boolean type
  - `BooleanType`: Represents boolean values.
* Datetime type
  - `DateType`: Represents values comprising values of fields year, month and day, without a
  time-zone.
  - `TimeType(precision)`: Represents values comprising values of fields hour, minute and second with the number of decimal digits `precision` following the decimal point in the seconds field, without a time-zone.
  The range of values is from `00:00:00` to `23:59:59` for min precision `0`, and to `23:59:59.999999999` for max precision `9`. The default precision is `6`.
    - Note: Apache Hive has no TIME type, so `TimeType` is not supported in Hive SerDe interop. Storing it in a Hive SerDe table (including `INSERT OVERWRITE DIRECTORY ... STORED AS`) or passing it to a Hive UDF/UDAF/UDTF raises an error rather than silently converting the value.
  - `TimestampType`: Timestamp with local time zone(TIMESTAMP_LTZ). It represents values comprising values of fields year, month, day,
  hour, minute, and second, with the session local time-zone. The timestamp value represents an
  absolute point in time.
  - `TimestampNTZType`: Timestamp without time zone(TIMESTAMP_NTZ). It represents values comprising values of fields year, month, day,
  hour, minute, and second. All operations are performed without taking any time zone into account.
    - Note: TIMESTAMP in Spark is a user-specified alias associated with one of the TIMESTAMP_LTZ and TIMESTAMP_NTZ variations.  Users can set the default timestamp type as `TIMESTAMP_LTZ`(default value) or `TIMESTAMP_NTZ` via the configuration `spark.sql.timestampType`.
  - `TimestampNTZNanosType(precision)` / `TimestampLTZNanosType(precision)`: Preview nanosecond-capable variants of `TIMESTAMP_NTZ` and `TIMESTAMP_LTZ` with fractional seconds precision `precision` in `[7, 9]`. Unparameterized `TIMESTAMP`, `TIMESTAMP_NTZ`, and `TIMESTAMP_LTZ` remain microsecond types. In schema-driven Dataset/DataFrame conversion, Spark maps `TimestampNTZNanosType` to `java.time.LocalDateTime` and `TimestampLTZNanosType` to `java.time.Instant`; values with more sub-micro digits than declared by `precision` are floor-truncated to that precision. Enable the preview feature with `SET spark.sql.timestampNanosTypes.enabled=true;` before using these types in schemas or SQL.
    - Note: Nanosecond precision is only available through the schema-driven APIs above. Typed encoders derived from `java.time.Instant`/`java.time.LocalDateTime` (for example `ds.as[T]` for a case class and `spark.createDataFrame(Seq(...))` without an explicit schema) bind these types to the microsecond `TIMESTAMP_LTZ`/`TIMESTAMP_NTZ` types, and typed Scala/Java UDFs such as `udf((i: java.time.Instant) => ...)` take microsecond inputs, so a nanosecond argument needs an explicit `CAST` to the microsecond type. Kryo encoders bypass the SQL type system entirely and likewise do not preserve nanoseconds. To retain nanoseconds, use a schema that declares `TimestampLTZNanosType`/`TimestampNTZNanosType` together with the schema-driven `Row`/`Encoders.row(schema)` path.
    - Note: The supported range is `0001-01-01` to `9999-12-31`, as for the microsecond types. Adding an interval (`+ INTERVAL`, `timestampadd`) past the internal limit of about years -290308 to +294247 (epoch microseconds in a 64-bit long) raises `DATETIME_OVERFLOW`, and casting a string past it returns `NULL`, or raises `CAST_INVALID_INPUT` under ANSI mode. Parquet `TIMESTAMP(NANOS)` and Avro `timestamp-nanos`/`local-timestamp-nanos` store a 64-bit count of epoch nanoseconds, so they only hold `1677-09-21 00:12:43.145224192` to `2262-04-11 23:47:16.854775807` UTC. Arrow `timestamp[ns]`, as used by pandas conversion and Spark Connect, starts one nanosecond later, at `1677-09-21 00:12:43.145224193` UTC, because pandas reserves the 64-bit minimum for `NaT`. Writing a value outside these ranges raises `DATETIME_OVERFLOW`.
    - Note: Subtracting timestamps when either operand has nanosecond precision is not supported yet, because the interval result has microsecond precision. Cast both operands to `TIMESTAMP_LTZ` or `TIMESTAMP_NTZ` to subtract at microsecond precision, or cast them to `TIMESTAMP_LTZ(9)` or `TIMESTAMP_NTZ(9)` and use `unix_nanos(end) - unix_nanos(start)` for the elapsed time in nanoseconds.

* Interval types
  - `YearMonthIntervalType(startField, endField)`: Represents a year-month interval which is made up of a contiguous subset of the following fields:
    - MONTH, months within years `[0..11]`,
    - YEAR, years in the range `[0..178956970]`.

    Individual interval fields are non-negative, but an interval itself can have a sign, and be negative.

    `startField` is the leftmost field, and `endField` is the rightmost field of the type. Valid values of `startField` and `endField` are 0(MONTH) and 1(YEAR). Supported year-month interval types are:
    
    |Year-Month Interval Type|SQL type|An instance of the type|
    |---------|----|-------------------|
    |`YearMonthIntervalType(YEAR, YEAR)` or `YearMonthIntervalType(YEAR)`|INTERVAL YEAR|`INTERVAL '2021' YEAR`|
    |`YearMonthIntervalType(YEAR, MONTH)`|INTERVAL YEAR TO MONTH|`INTERVAL '2021-07' YEAR TO MONTH`|
    |`YearMonthIntervalType(MONTH, MONTH)` or `YearMonthIntervalType(MONTH)`|INTERVAL MONTH|`INTERVAL '10' MONTH`|

  - `DayTimeIntervalType(startField, endField)`: Represents a day-time interval which is made up of a contiguous subset of the following fields:
    - SECOND, seconds within minutes and possibly fractions of a second `[0..59.999999]`,
    - MINUTE, minutes within hours `[0..59]`,
    - HOUR, hours within days `[0..23]`,
    - DAY, days in the range `[0..106751991]`.

    Individual interval fields are non-negative, but an interval itself can have a sign, and be negative.

    `startField` is the leftmost field, and `endField` is the rightmost field of the type. Valid values of `startField` and `endField` are 0 (DAY), 1 (HOUR), 2 (MINUTE), 3 (SECOND). Supported day-time interval types are:

    |Day-Time Interval Type|SQL type|An instance of the type|
    |---------|----|-------------------|
    |`DayTimeIntervalType(DAY, DAY)` or `DayTimeIntervalType(DAY)`|INTERVAL DAY|`INTERVAL '100' DAY`|
    |`DayTimeIntervalType(DAY, HOUR)`|INTERVAL DAY TO HOUR|`INTERVAL '100 10' DAY TO HOUR`|
    |`DayTimeIntervalType(DAY, MINUTE)`|INTERVAL DAY TO MINUTE|`INTERVAL '100 10:30' DAY TO MINUTE`|
    |`DayTimeIntervalType(DAY, SECOND)`|INTERVAL DAY TO SECOND|`INTERVAL '100 10:30:40.999999' DAY TO SECOND`|
    |`DayTimeIntervalType(HOUR, HOUR)` or `DayTimeIntervalType(HOUR)`|INTERVAL HOUR|`INTERVAL '123' HOUR`|
    |`DayTimeIntervalType(HOUR, MINUTE)`|INTERVAL HOUR TO MINUTE|`INTERVAL '123:10' HOUR TO MINUTE`|
    |`DayTimeIntervalType(HOUR, SECOND)`|INTERVAL HOUR TO SECOND|`INTERVAL '123:10:59' HOUR TO SECOND`|
    |`DayTimeIntervalType(MINUTE, MINUTE)` or `DayTimeIntervalType(MINUTE)`|INTERVAL MINUTE|`INTERVAL '1000' MINUTE`|
    |`DayTimeIntervalType(MINUTE, SECOND)`|INTERVAL MINUTE TO SECOND|`INTERVAL '1000:01.001' MINUTE TO SECOND`|
    |`DayTimeIntervalType(SECOND, SECOND)` or `DayTimeIntervalType(SECOND)`|INTERVAL SECOND|`INTERVAL '1000.000001' SECOND`|

* Spatial types
  Spatial objects as defined in the [OGC Simple Feature Access](https://portal.ogc.org/files/?artifact_id=25355) specification.
  - `GeometryType`: Represents GEOMETRY values, spatial objects in a Cartesian coordinate system. The type can be fixed to a single SRID, e.g. `geometry(4326)`, or allow mixed SRIDs with `geometry(any)`. In SQL, `GEOMETRY` columns must always be declared with an explicit SRID or `ANY`.
  - `GeographyType`: Represents GEOGRAPHY values, spatial objects in a geographic coordinate system (latitude/longitude). Edge interpolation is always SPHERICAL. The type can be fixed to a single geographic SRID, e.g. `geography(4326)`, or allow mixed SRIDs with `geography(any)`. In SQL, `GEOGRAPHY` columns must always be declared with an explicit SRID or `ANY`.
  For more details and built-in functions, see [Geospatial (Geometry/Geography) types](sql-ref-geospatial-types.html).

* Complex types
  - `ArrayType(elementType, containsNull)`: Represents values comprising a sequence of
  elements with the type of `elementType`. `containsNull` is used to indicate if
  elements in a `ArrayType` value can have `null` values.
  - `MapType(keyType, valueType, valueContainsNull)`:
  Represents values comprising a set of key-value pairs. The data type of keys is
  described by `keyType` and the data type of values is described by `valueType`.
  For a `MapType` value, keys are not allowed to have `null` values. `valueContainsNull`
  is used to indicate if values of a `MapType` value can have `null` values.
  - `StructType(fields)`: Represents values with the structure described by
  a sequence of `StructField`s (`fields`).
    * `StructField(name, dataType, nullable)`: Represents a field in a `StructType`.
    The name of a field is indicated by `name`. The data type of a field is indicated
    by `dataType`. `nullable` is used to indicate if values of these fields can have
    `null` values.

<div class="codetabs">

<div data-lang="python"  markdown="1">

All data types of Spark SQL are located in the package of `pyspark.sql.types`.
You can access them by doing
{% highlight python %}
from pyspark.sql.types import *
{% endhighlight %}

|Data type|Value type in Python|API to access or create a data type|
|---------|--------------------|-----------------------------------|
|**ByteType**|int<br/>**Note:** Numbers will be converted to 1-byte signed integer numbers at runtime. Please make sure that numbers are within the range of -128 to 127.|ByteType()|
|**ShortType**|int<br/>**Note:** Numbers will be converted to 2-byte signed integer numbers at runtime. Please make sure that numbers are within the range of -32768 to 32767.|ShortType()|
|**IntegerType**|int|IntegerType()|
|**LongType**|int<br/>**Note:** Numbers will be converted to 8-byte signed integer numbers at runtime. Please make sure that numbers are within the range of -9223372036854775808 to 9223372036854775807. Otherwise, please convert data to decimal.Decimal and use DecimalType.|LongType()|
|**FloatType**|float<br/>**Note:** Numbers will be converted to 4-byte single-precision floating point numbers at runtime.|FloatType()|
|**DoubleType**|float|DoubleType()|
|**DecimalType**|decimal.Decimal|DecimalType()|
|**StringType**|str|StringType()|
|**CharType(length)**|str|CharType(length)|
|**VarcharType(length)**|str|VarcharType(length)|
|**BinaryType**|bytes|BinaryType()|
|**UuidType**|uuid.UUID (classic PySpark)|UuidType()|
|**BooleanType**|bool|BooleanType()|
|**TimestampType**|datetime.datetime|TimestampType()|
|**TimestampNTZType**|datetime.datetime|TimestampNTZType()|
|**DateType**|datetime.date|DateType()|
|**TimeType**|datetime.time|TimeType()|
|**DayTimeIntervalType**|datetime.timedelta|DayTimeIntervalType()|
|**GeometryType**|Geometry|GeometryType(*srid*)<br/>**Note:** *srid* is required and may be an `int` or the string `"ANY"`.|
|**GeographyType**|Geography|GeographyType(*srid*)<br/>**Note:** *srid* is required and may be an `int` or the string `"ANY"`.|
|**ArrayType**|list, tuple, or array|ArrayType(*elementType*, [*containsNull*])<br/>**Note:**The default value of *containsNull* is True.|
|**MapType**|dict|MapType(*keyType*, *valueType*, [*valueContainsNull]*)<br/>**Note:**The default value of *valueContainsNull* is True.|
|**StructType**|list or tuple|StructType(*fields*)<br/>**Note:** *fields* is a Seq of StructFields. Also, two fields with the same name are not allowed.|
|**StructField**|The value type in Python of the data type of this field<br/>(For example, Int for a StructField with the data type IntegerType)|StructField(*name*, *dataType*, [*nullable*])<br/>**Note:** The default value of *nullable* is True.|

</div>

<div data-lang="scala"  markdown="1">

All data types of Spark SQL are located in the package `org.apache.spark.sql.types`.
You can access them by doing

{% include_example data_types scala/org/apache/spark/examples/sql/SparkSQLExample.scala %}

|Data type|Value type in Scala|API to access or create a data type|
|---------|-------------------|-----------------------------------|
|**ByteType**|Byte|ByteType|
|**ShortType**|Short|ShortType|
|**IntegerType**|Int|IntegerType|
|**LongType**|Long|LongType|
|**FloatType**|Float|FloatType|
|**DoubleType**|Double|DoubleType|
|**DecimalType**|java.math.BigDecimal|DecimalType|
|**StringType**|String|StringType|
|**CharType(length)**|String|CharType(length)|
|**VarcharType(length)**|String|VarcharType(length)|
|**BinaryType**|Array[Byte]|BinaryType|
|**UuidType**|java.util.UUID|UuidType|
|**BooleanType**|Boolean|BooleanType|
|**TimestampType**|java.time.Instant or java.sql.Timestamp|TimestampType|
|**TimestampNTZType**|java.time.LocalDateTime|TimestampNTZType|
|**TimestampLTZNanosType(precision)**|java.time.Instant|TimestampLTZNanosType(precision)|
|**TimestampNTZNanosType(precision)**|java.time.LocalDateTime|TimestampNTZNanosType(precision)|
|**DateType**|java.time.LocalDate or java.sql.Date|DateType|
|**TimeType**|java.time.LocalTime|TimeType|
|**YearMonthIntervalType**|java.time.Period|YearMonthIntervalType|
|**DayTimeIntervalType**|java.time.Duration|DayTimeIntervalType|
|**GeometryType**|org.apache.spark.sql.types.Geometry|GeometryType(*srid*)|
|**GeographyType**|org.apache.spark.sql.types.Geography|GeographyType(*srid*)|
|**ArrayType**|scala.collection.Seq|ArrayType(*elementType*, [*containsNull]*)<br/>**Note:** The default value of *containsNull* is true.|
|**MapType**|scala.collection.Map|MapType(*keyType*, *valueType*, [*valueContainsNull]*)<br/>**Note:** The default value of *valueContainsNull* is true.|
|**StructType**|org.apache.spark.sql.Row|StructType(*fields*)<br/>**Note:** *fields* is a Seq of StructFields. Also, two fields with the same name are not allowed.|
|**StructField**|The value type in Scala of the data type of this field(For example, Int for a StructField with the data type IntegerType)|StructField(*name*, *dataType*, [*nullable*])<br/>**Note:** The default value of *nullable* is true.|

</div>

<div data-lang="java" markdown="1">

All data types of Spark SQL are located in the package of
`org.apache.spark.sql.types`. To access or create a data type,
please use factory methods provided in
`org.apache.spark.sql.types.DataTypes`.

|Data type|Value type in Java|API to access or create a data type|
|---------|------------------|-----------------------------------|
|**ByteType**|byte or Byte|DataTypes.ByteType|
|**ShortType**|short or Short|DataTypes.ShortType|
|**IntegerType**|int or Integer|DataTypes.IntegerType|
|**LongType**|long or Long|DataTypes.LongType|
|**FloatType**|float or Float|DataTypes.FloatType|
|**DoubleType**|double or Double|DataTypes.DoubleType|
|**DecimalType**|java.math.BigDecimal|DataTypes.createDecimalType()<br/>DataTypes.createDecimalType(*precision*, *scale*).|
|**StringType**|String|DataTypes.StringType|
|**CharType(length)**|String|DataTypes.createCharType(length)|
|**VarcharType(length)**|String|DataTypes.createVarcharType(length)|
|**BinaryType**|byte[]|DataTypes.BinaryType|
|**UuidType**|java.util.UUID|DataTypes.UuidType|
|**BooleanType**|boolean or Boolean|DataTypes.BooleanType|
|**TimestampType**|java.time.Instant or java.sql.Timestamp|DataTypes.TimestampType|
|**TimestampNTZType**|java.time.LocalDateTime|DataTypes.TimestampNTZType|
|**DateType**|java.time.LocalDate or java.sql.Date|DataTypes.DateType|
|**TimeType**|java.time.LocalTime|DataTypes.TimeType|
|**YearMonthIntervalType**|java.time.Period|DataTypes.YearMonthIntervalType|
|**DayTimeIntervalType**|java.time.Duration|DataTypes.DayTimeIntervalType|
|**GeometryType**|org.apache.spark.sql.types.Geometry|DataTypes.createGeometryType(*srid*)|
|**GeographyType**|org.apache.spark.sql.types.Geography|DataTypes.createGeographyType(*srid*)|
|**ArrayType**|java.util.List|DataTypes.createArrayType(*elementType*)<br/>**Note:** The value of *containsNull* will be true.<br/>DataTypes.createArrayType(*elementType*, *containsNull*).|
|**MapType**|java.util.Map|DataTypes.createMapType(*keyType*, *valueType*)<br/>**Note:** The value of *valueContainsNull* will be true.<br/>DataTypes.createMapType(*keyType*, *valueType*, *valueContainsNull*)|
|**StructType**|org.apache.spark.sql.Row|DataTypes.createStructType(*fields*)<br/>**Note:** *fields* is a List or an array of StructFields.Also, two fields with the same name are not allowed.|
|**StructField**|The value type in Java of the data type of this field (For example, int for a StructField with the data type IntegerType)|DataTypes.createStructField(*name*, *dataType*, *nullable*)| 

</div>

<div data-lang="SQL"  markdown="1">

The following table shows the type names as well as aliases used in Spark SQL parser for each data type.

|Data type|SQL name|
|---------|--------|
|**BooleanType**|BOOLEAN|
|**ByteType**|BYTE, TINYINT|
|**ShortType**|SHORT, SMALLINT|
|**IntegerType**|INT, INTEGER|
|**LongType**|LONG, BIGINT|
|**FloatType**|FLOAT, REAL|
|**DoubleType**|DOUBLE|
|**DateType**|DATE|
|**TimeType**|TIME, TIME(p)|
|**TimestampType**|TIMESTAMP, TIMESTAMP_LTZ|
|**TimestampNTZType**|TIMESTAMP_NTZ|
|**StringType**|STRING|
|**CharType(length)**|CHAR(length)|
|**VarcharType(length)**|VARCHAR(length)|
|**BinaryType**|BINARY|
|**UuidType**|UUID|
|**DecimalType**|DECIMAL, DEC, NUMERIC|
|**YearMonthIntervalType**|INTERVAL YEAR, INTERVAL YEAR TO MONTH, INTERVAL MONTH|
|**DayTimeIntervalType**|INTERVAL DAY, INTERVAL DAY TO HOUR, INTERVAL DAY TO MINUTE, INTERVAL DAY TO SECOND, INTERVAL HOUR, INTERVAL HOUR TO MINUTE, INTERVAL HOUR TO SECOND, INTERVAL MINUTE, INTERVAL MINUTE TO SECOND, INTERVAL SECOND|
|**GeometryType**|GEOMETRY(*srid*) or GEOMETRY(ANY)|
|**GeographyType**|GEOGRAPHY(*srid*) or GEOGRAPHY(ANY)|
|**ArrayType**|ARRAY\<element_type>|
|**StructType**|STRUCT<field1_name: field1_type, field2_name: field2_type, ...><br/> **Note:** ':' is optional.|
|**MapType**|MAP<key_type, value_type>|

</div>
</div>

### UUID type

Set `spark.sql.uuidType.enabled` to `true` before using `UUID` in a query or table schema.
`typeof` reports `uuid`. Spark can decode schema JSON containing `"uuid"` even with the preview off.

Every 128-bit pattern is valid, including the all-zero UUID, which is distinct from `NULL`.
Spark compares UUIDs by their 16 unsigned bytes, most significant byte first. For example,
a UUID beginning with `7fff` sorts before one beginning with `8000`. The order can differ
from `java.util.UUID.compareTo`, which compares signed halves.

Use a [UUID literal](sql-ref-literals.html#uuid-literal) such as
`UUID '550e8400-e29b-41d4-a716-446655440000'` for a constant. For a string column, use
`CAST(id AS UUID)` or `TRY_CAST(id AS UUID)`. Both accept 32 hexadecimal digits with or
without the standard hyphens. `TRY_CAST` returns `NULL` for malformed text. Casting a UUID
to `STRING` produces 36 lowercase characters including hyphens. Casting it to `VARIANT`
preserves the UUID tag and all 128 bits.

The existing `uuid([seed])` function still returns `STRING`. To generate a `UUID`, use
`uuidv4([seed])` or `uuidv7()`. Both are nondeterministic.
Version 7 includes the current Unix time in milliseconds but does not guarantee increasing
values. `uuid_extract_version` returns the RFC version (1 through 8) as a `SMALLINT`.
`uuid_extract_timestamp` returns a `TIMESTAMP` for versions 1, 6 and 7. Each extractor
returns `NULL` if the requested information is unavailable. The timestamp extractor also
returns `NULL` if a version 7 UUID encodes an instant beyond year 9999.

The DataFrame examples use an existing classic `SparkSession` named `spark`.

<div class="codetabs">

<div data-lang="SQL" markdown="1">

```sql
SET spark.sql.uuidType.enabled=true;

SELECT CAST(id AS STRING) AS id_text, uuid_extract_version(id) AS version
FROM (SELECT TRY_CAST(raw_id AS UUID) AS id
      FROM VALUES ('550E8400E29B41D4A716446655440000'), ('bad') AS t(raw_id))
ORDER BY id NULLS LAST;
-- 550e8400-e29b-41d4-a716-446655440000  4
-- NULL                                  NULL

SELECT uuid_extract_version(uuidv4(42)), uuid_extract_timestamp(uuidv7()) IS NOT NULL;
-- 4  true
```

</div>

<div data-lang="python" markdown="1">

Classic PySpark infers `UuidType` from Python `uuid.UUID` objects. Supply a schema
such as `"id UUID"` if every value is `None`.

```python
import uuid
from pyspark.sql.types import UuidType

spark.conf.set("spark.sql.uuidType.enabled", "true")
value = uuid.UUID("550e8400-e29b-41d4-a716-446655440000")
df = spark.createDataFrame([(value,), (None,)], ["id"])
assert df.schema["id"].dataType == UuidType()
assert [row.id for row in df.collect()] == [value, None]
```

</div>

<div data-lang="scala" markdown="1">

```scala
import java.util.UUID
import org.apache.spark.sql.Row
import org.apache.spark.sql.types.{StructType, UuidType}

spark.conf.set("spark.sql.uuidType.enabled", "true")
val value = UUID.fromString("550e8400-e29b-41d4-a716-446655440000")
val schema = new StructType().add("id", UuidType)
val df = spark.createDataFrame(java.util.List.of(Row(value)), schema)
assert(df.first().getAs[UUID]("id") == value)
```

</div>

<div data-lang="java" markdown="1">

```java
import java.util.List;
import java.util.UUID;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

spark.conf().set("spark.sql.uuidType.enabled", "true");
UUID value = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
StructType schema = new StructType().add("id", DataTypes.UuidType);
var df = spark.createDataFrame(List.of(RowFactory.create(value)), schema);
UUID id = df.first().getAs("id");
assert value.equals(id);
```

</div>
</div>

[Parquet](sql-data-sources-parquet.html#uuid-columns) stores native UUIDs.
[JSON](sql-data-sources-json.html#uuid-values) uses strings and requires an explicit
schema to read them as UUIDs. Native UUID columns are unsupported in ORC, Avro and Protobuf.

The Python and JVM Spark Connect clients cannot round-trip UUID columns in this preview.
Return `CAST(id AS STRING)` from the server query. For input, send canonical text and
apply `CAST(... AS UUID)` on the server.

Spark Thrift Server reports top-level UUID result columns as `STRING` and returns canonical
UUID text without an explicit cast.

### Floating Point Special Values

Spark SQL supports several special floating point values in a case-insensitive manner:

 * Inf/+Inf/Infinity/+Infinity: positive infinity
   * ```FloatType```: equivalent to Scala <code>Float.PositiveInfinity</code>.
   * ```DoubleType```: equivalent to Scala <code>Double.PositiveInfinity</code>.
 * -Inf/-Infinity: negative infinity
   * ```FloatType```: equivalent to Scala <code>Float.NegativeInfinity</code>.
   * ```DoubleType```: equivalent to Scala <code>Double.NegativeInfinity</code>.
 * NaN: not a number
   * ```FloatType```: equivalent to Scala <code>Float.NaN</code>.
   * ```DoubleType```:  equivalent to Scala <code>Double.NaN</code>.

#### Positive/Negative Infinity Semantics

There is special handling for positive and negative infinity. They have the following semantics:

 * Positive infinity multiplied by any positive value returns positive infinity.
 * Negative infinity multiplied by any positive value returns negative infinity.
 * Positive infinity multiplied by any negative value returns negative infinity.
 * Negative infinity multiplied by any negative value returns positive infinity.
 * Positive/negative infinity multiplied by 0 returns NaN.
 * Positive/negative infinity is equal to itself.
 * In aggregations, all positive infinity values are grouped together. Similarly, all negative infinity values are grouped together.
 * Positive infinity and negative infinity are treated as normal values in join keys.
 * Positive infinity sorts lower than NaN and higher than any other values.
 * Negative infinity sorts lower than any other values.

#### NaN Semantics

There is special handling for not-a-number (NaN) when dealing with `float` or `double` types that
do not exactly match standard floating point semantics.
Specifically:

 * NaN = NaN returns true.
 * In aggregations, all NaN values are grouped together.
 * NaN is treated as a normal value in join keys.
 * NaN values go last when in ascending order, larger than any other numeric value.

#### Examples

```sql
SELECT double('infinity') AS col;
+--------+
|     col|
+--------+
|Infinity|
+--------+

SELECT float('-inf') AS col;
+---------+
|      col|
+---------+
|-Infinity|
+---------+

SELECT float('NaN') AS col;
+---+
|col|
+---+
|NaN|
+---+

SELECT double('infinity') * 0 AS col;
+---+
|col|
+---+
|NaN|
+---+

SELECT double('-infinity') * (-1234567) AS col;
+--------+
|     col|
+--------+
|Infinity|
+--------+

SELECT double('infinity') < double('NaN') AS col;
+----+
| col|
+----+
|true|
+----+

SELECT double('NaN') = double('NaN') AS col;
+----+
| col|
+----+
|true|
+----+

SELECT double('inf') = double('infinity') AS col;
+----+
| col|
+----+
|true|
+----+

CREATE TABLE test (c1 int, c2 double);
INSERT INTO test VALUES
  (1, double('infinity')),
  (2, double('infinity')),
  (3, double('inf')),
  (4, double('-inf')),
  (5, double('NaN')),
  (6, double('NaN')),
  (7, double('-infinity'))
;
SELECT COUNT(*), c2
FROM test
GROUP BY c2
ORDER BY c2;
+---------+---------+
| count(1)|       c2|
+---------+---------+
|        2|-Infinity|
|        3| Infinity|
|        2|      NaN|
+---------+---------+
```
