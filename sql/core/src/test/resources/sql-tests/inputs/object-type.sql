--SET spark.sql.objectType.enabled=true
--SET spark.sql.caseSensitive=false
--SET spark.sql.catalog.testcat=org.apache.spark.sql.connector.catalog.InMemoryTableCatalog

-- ASSERT: empty OBJECT is allowed.
SELECT typeof(CAST(NULL AS OBJECT<>));

-- ASSERT ERROR: duplicate attributes, including case-insensitive matches, are rejected.
SELECT typeof(CAST(NULL AS OBJECT<a INT, a INT>));
SELECT typeof(CAST(NULL AS OBJECT<A INT, a INT>));
SELECT typeof(CAST(NULL AS ARRAY<OBJECT<A INT, a INT>>));

-- ASSERT ERROR: empty attribute names are rejected.
SELECT typeof(CAST(NULL AS OBJECT<`` INT>));

-- ASSERT: STRUCT still accepts duplicate and empty field names.
SELECT typeof(CAST(NULL AS STRUCT<A INT, a INT, `` INT>));

SET spark.sql.caseSensitive=true;

-- ASSERT: differently cased names are distinct under the case-sensitive resolver.
SELECT typeof(CAST(NULL AS OBJECT<A INT, a INT>));

-- ASSERT ERROR: exact duplicates and empty names are still rejected.
SELECT typeof(CAST(NULL AS OBJECT<a INT, a INT>));
SELECT typeof(CAST(NULL AS OBJECT<`` INT>));

SET spark.sql.objectType.enabled=false;

-- ASSERT ERROR: OBJECT syntax is gated before attribute validation when disabled.
SELECT typeof(CAST(NULL AS OBJECT<>));
SELECT typeof(CAST(NULL AS OBJECT<a INT, a INT>));

-- ASSERT: disabling OBJECT does not affect STRUCT.
SELECT typeof(CAST(NULL AS STRUCT<A INT, a INT, `` INT>));

-- ASSERT: DESCRIBE and EXPLAIN show the OBJECT type and its attributes.
SET spark.sql.objectType.enabled=true;
DESCRIBE QUERY SELECT object('a', 1, 'n', object('x', 'y')) AS o;
EXPLAIN EXTENDED SELECT object('a', 1, 'n', object('x', 'y')) AS o;
EXPLAIN EXTENDED SELECT CAST(NULL AS OBJECT<firstname STRING, `last name` STRING>) AS o;

-- Declared function returns use name-checked positional OBJECT assignment.
SET spark.sql.caseSensitive=false;
CREATE TEMPORARY FUNCTION object_return_exact()
  RETURNS OBJECT<a INT> RETURN object('A', 1);
SELECT object_return_exact();
DROP TEMPORARY FUNCTION object_return_exact;

CREATE TEMPORARY FUNCTION object_return_widen()
  RETURNS OBJECT<a BIGINT> RETURN object('A', 1);
SELECT object_return_widen();
DROP TEMPORARY FUNCTION object_return_widen;

-- ASSERT ERROR: reordered, renamed, degree-mismatched, incompatible, nullable, and STRUCT/OBJECT
-- return assignments are rejected.
CREATE TEMPORARY FUNCTION object_return_reordered()
  RETURNS OBJECT<a INT, b STRING> RETURN object('b', 1, 'a', 'x');
CREATE TEMPORARY FUNCTION object_return_renamed()
  RETURNS OBJECT<a INT, b STRING> RETURN object('renamed', 1, 'b', 'x');
CREATE TEMPORARY FUNCTION object_return_degree()
  RETURNS OBJECT<a INT, b STRING> RETURN object('a', 1);
CREATE TEMPORARY FUNCTION object_return_incompatible()
  RETURNS OBJECT<a INT> RETURN object('a', array(1));
CREATE TEMPORARY FUNCTION object_return_nullable()
  RETURNS OBJECT<a INT NOT NULL> RETURN object('a', CAST(NULL AS INT));
CREATE TEMPORARY FUNCTION object_return_struct()
  RETURNS OBJECT<a INT> RETURN named_struct('a', 1);
CREATE TEMPORARY FUNCTION struct_return_object()
  RETURNS STRUCT<a: INT> RETURN object('a', 1);

-- Function arguments and parameter defaults are assigned by the same rule.
CREATE TEMPORARY FUNCTION object_param(
    o OBJECT<a BIGINT, b STRING> DEFAULT object('a', 1, 'b', 'd'))
  RETURNS STRING RETURN to_json(named_struct('t', typeof(o), 's', CAST(o AS STRING)));
SELECT object_param(), object_param(object('A', 2, 'b', NULL)), object_param(NULL);
-- ASSERT ERROR: an argument with other attribute names, or a STRUCT, is rejected.
SELECT object_param(object('b', 1, 'a', 'x'));
SELECT object_param(named_struct('a', 1, 'b', 'x'));
DROP TEMPORARY FUNCTION object_param;

-- Default expressions use the same OBJECT assignment rule.
CREATE TABLE testcat.object_default_exact (
  o OBJECT<a INT> DEFAULT object('A', 1)) USING parquet;
INSERT INTO testcat.object_default_exact VALUES (DEFAULT);
SELECT * FROM testcat.object_default_exact;
DROP TABLE testcat.object_default_exact;

CREATE TABLE testcat.object_default_widen (
  o OBJECT<a BIGINT> DEFAULT object('A', 1)) USING parquet;
INSERT INTO testcat.object_default_widen VALUES (DEFAULT);
SELECT * FROM testcat.object_default_widen;
DROP TABLE testcat.object_default_widen;

-- ASSERT ERROR: invalid OBJECT defaults are rejected.
CREATE TABLE testcat.object_default_reordered (
  o OBJECT<a INT, b STRING> DEFAULT object('b', 1, 'a', 'x')) USING parquet;
CREATE TABLE testcat.object_default_renamed (
  o OBJECT<a INT, b STRING> DEFAULT object('renamed', 1, 'b', 'x')) USING parquet;
CREATE TABLE testcat.object_default_degree (
  o OBJECT<a INT, b STRING> DEFAULT object('a', 1)) USING parquet;
CREATE TABLE testcat.object_default_incompatible (
  o OBJECT<a INT> DEFAULT object('a', array(1))) USING parquet;
CREATE TABLE testcat.object_default_nullable (
  o OBJECT<a INT NOT NULL> DEFAULT object('a', CAST(NULL AS INT))) USING parquet;
CREATE TABLE testcat.object_default_struct (
  o OBJECT<a INT> DEFAULT named_struct('a', 1)) USING parquet;
CREATE TABLE testcat.struct_default_object (
  s STRUCT<a: INT> DEFAULT object('a', 1)) USING parquet;

-- The resolver controls name matching for function returns and defaults.
SET spark.sql.caseSensitive=true;
CREATE TEMPORARY FUNCTION object_return_case_sensitive()
  RETURNS OBJECT<A INT> RETURN object('a', 1);
CREATE TABLE testcat.object_default_case_sensitive (
  o OBJECT<A INT> DEFAULT object('a', 1)) USING parquet;

SET spark.sql.caseSensitive=false;
