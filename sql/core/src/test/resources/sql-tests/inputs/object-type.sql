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

-- OBJECT_PICK projects source attributes in key order and preserves OBJECT identity.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SELECT object_pick(object('a', 1, 'b', 'x'), 'b', 'a');
SELECT typeof(object_pick(object('a', 1, 'b', 'x'), 'b', 'a'));
SELECT typeof(object_pick(object('Camel', 1, 'b', 2), 'camel'));
SELECT object_pick(
  object('a', CAST(NULL AS INT), 'nested', object('x', 2)), 'nested', 'a');
SELECT object_pick(CAST(NULL AS OBJECT<a INT, b STRING>), 'b');
-- Attributes that ROLLUP makes nullable.
SELECT object_pick(object('x', id, 'y', 1), 'y', 'x') FROM range(2)
  GROUP BY ROLLUP(id) ORDER BY id;
SELECT object_pick(object('s', s), 's') FROM VALUES ('q') t(s) GROUP BY ROLLUP(s) ORDER BY s;
-- A nested OBJECT attribute that ROLLUP makes nullable.
SELECT object_pick(object('n', object('x', id)), 'n') FROM range(2) GROUP BY ROLLUP(id) ORDER BY id;
SELECT object_pick(object('n', array(object('x', id))), 'n') FROM range(2) GROUP BY ROLLUP(id)
  ORDER BY id;

-- ASSERT ERROR: at least one key is required.
SELECT object_pick(object('a', 1));

-- ASSERT ERROR: keys must resolve once, be unique, and be nonempty foldable strings.
SELECT object_pick(object('a', 1), 'missing');
SELECT object_pick(object('a', 1), 'a', 'A');
SELECT object_pick(object('a', 1), k) FROM VALUES ('a') AS t(k);
SELECT object_pick(object('a', 1), NULL);
SELECT object_pick(object('a', 1), '');
SELECT object_pick(object('a', 1), 1);

-- ASSERT ERROR: the first argument must be OBJECT.
SELECT object_pick(named_struct('a', 1), 'a');

SET spark.sql.caseSensitive=true;
SELECT object_pick(object('A', 1, 'a', 2), 'a', 'A');
-- ASSERT ERROR: differently cased keys do not resolve in case-sensitive mode.
SELECT object_pick(object('a', 1), 'A');

-- ASSERT ERROR: OBJECT_PICK is feature gated even when its input is not OBJECT.
SET spark.sql.objectType.enabled=false;
SELECT object_pick(named_struct('a', 1), 'a');

-- Equality compares OBJECT values whose attribute names match in order (SPARK-62160).
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SET spark.sql.ansi.enabled=true;
SELECT object('a', 1, 'b', 2) = object('a', 1, 'b', 2);
SELECT object('a', 1, 'b', 2) = object('a', 1, 'b', 3);
SELECT object('a', 1, 'b', 2) <> object('a', 1, 'b', 3);
SELECT object('a', 1, 'b', 2) <=> object('a', 1, 'b', 2);
SELECT object('a', 1) <=> NULL;
SELECT object('a', 1) IS DISTINCT FROM object('a', 2);
SELECT object('a', 1) IS DISTINCT FROM object('a', 1);
SELECT object('a', 1) IS NOT DISTINCT FROM object('a', 1);
SELECT object('a', 1) IS NOT DISTINCT FROM object('a', 2);

-- Attribute names match under the case-insensitive resolver.
SELECT object('a', 1) = object('A', 1);
SET spark.sql.caseSensitive=true;
SELECT object('a', 1) = object('A', 1);
SET spark.sql.caseSensitive=false;

-- Corresponding attribute types coerce like STRUCT fields.
SELECT object('a', 1) = object('a', 1L);
SELECT object('a', 1) = object('a', CAST(NULL AS BIGINT));
SELECT object('a', CAST(NULL AS INT)) = object('a', CAST(NULL AS INT));
SELECT object('n', object('x', 1)) = object('n', object('x', 1));
SELECT object('n', object('x', 1)) = object('n', object('x', 2));
SELECT object() = object();
SELECT object() <=> CAST(NULL AS OBJECT<>);

-- Empty OBJECT and nonempty OBJECT are different types.
SELECT object() = object('a', 1);

-- ASSERT ERROR: name, order, and attribute-type mismatches fail analysis.
SELECT object('a', 1, 'b', 2) = object('a', 1, 'c', 2);
SELECT object('a', 1, 'b', 2) = object('b', 2, 'a', 1);
SELECT object('a', 1) = object('a', 'x');

-- ASSERT ERROR: OBJECT and STRUCT remain incompatible in equality.
SELECT object('a', 1) = named_struct('a', 1);

-- STRUCT equality remains positional and name-insensitive.
SELECT named_struct('a', 1) = named_struct('b', 1);
SELECT named_struct('a', 1, 'b', 2) = named_struct('b', 2, 'a', 1);
SELECT named_struct('a', CAST(NULL AS INT)) = named_struct('a', CAST(NULL AS INT));

-- ASSERT ERROR: ordering comparisons still reject OBJECT.
SELECT object('a', 1) < object('a', 2);
SELECT object('a', 1) <= object('a', 2);
SELECT object('a', 1) > object('a', 2);
SELECT object('a', 1) >= object('a', 2);
SELECT o FROM (SELECT object('a', 1) AS o) ORDER BY o;

-- Explicit CAST between OBJECT types with the same attribute names in the same order.
SELECT CAST(object('a', 1) AS OBJECT<a BIGINT>);
SELECT CAST(CAST(NULL AS OBJECT<a INT>) AS OBJECT<a BIGINT>);
SELECT object('a', '1', 'O', object('b', 2.5)) :: OBJECT<A INT, o OBJECT<b STRING>>;
SELECT typeof(CAST(array(object('a', 1)) AS ARRAY<OBJECT<a STRING>>));
-- ASSERT ERROR: other names, another order or number of attributes, or no cast of an attribute.
SELECT CAST(object('a', 1) AS OBJECT<b INT>);
SELECT CAST(object('a', 1, 'b', 2) AS OBJECT<b INT, a INT>);
SELECT CAST(object('a', 1) AS OBJECT<a INT, b INT>);
SELECT CAST(object('a', true) AS OBJECT<a DATE>);
-- ASSERT ERROR: TRY_CAST between OBJECT types, and CAST between OBJECT and STRUCT.
SELECT TRY_CAST(object('a', 1) AS OBJECT<a BIGINT>);
SELECT CAST(object('a', 1) AS STRUCT<a INT>);
SELECT CAST(named_struct('a', 1) AS OBJECT<a INT>);

-- Optimizer nullability changes on one side of an OBJECT equality keep the plan valid.
SELECT object('a', r.id) = object('a', IF(l.id = 1, NULL, l.id))
  FROM range(3) l LEFT JOIN range(3) r ON l.id = r.id WHERE r.id >= 0
  ORDER BY l.id;
SELECT object('a', IF(1 = 1, id, NULL)) = object('a', IF(id = 1, NULL, id))
  FROM range(3) ORDER BY id;
SELECT l.id
  FROM range(3) l JOIN range(3) r
    ON object('a', IF(1 = 1, l.id, NULL)) = object('a', IF(r.id = 1, NULL, r.id))
  ORDER BY l.id;

-- NULLIF and USING with OBJECT equality.
SELECT NULLIF(object('a', 1), object('a', 1)), NULLIF(object('a', 1), object('a', 2));
SELECT o FROM (SELECT object('a', 1) AS o) l JOIN (SELECT object('a', 1L) AS o) r USING (o);

-- ASSERT ERROR: OBJECT nested inside ARRAY or STRUCT is not yet comparable for equality.
SELECT array(object('a', 1)) = array(object('a', 1));

-- Field access reads OBJECT attributes as STRUCT fields.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SELECT object('a', 1, 'b', 'x').a;
SELECT object('a', 1, 'b', 'x').B;
SELECT object('a', 1, 'b', 'x').`b`;
SELECT object('n', object('x', 2)).n.x;
SELECT typeof(object('n', object('x', 2)).n);
SELECT o.a, t.o.n.x FROM (SELECT object('a', v, 'n', object('x', v + 1)) AS o
  FROM VALUES (1) AS s(v)) AS t;
SELECT CAST(NULL AS OBJECT<a INT>).a;
SELECT object('a', CAST(NULL AS INT)).a;

-- Field access through generators and lambdas keeps the OBJECT whole.
SELECT c.o.a, c.t FROM (SELECT array(named_struct('o', object('a', 1, 'b', 'x'), 't', 10)) AS arr)
  LATERAL VIEW explode(arr) g AS c;
SELECT e.a FROM (SELECT array(object('a', 1), object('a', 2)) AS objs)
  LATERAL VIEW explode(objs) g AS e;
SELECT transform(arr, x -> x.o.a), transform(arr, x -> x.o)
  FROM (SELECT array(named_struct('o', object('a', 1, 'b', 'x'))) AS arr);

-- ASSERT ERROR: a nested field of an OBJECT cannot be excluded, but the whole column can.
SELECT * EXCEPT (o.a) FROM (SELECT object('a', 1, 'b', 2) AS o);
SELECT * EXCEPT (o) FROM (SELECT 1 AS id, object('a', 1, 'b', 2) AS o);

-- ASSERT ERROR: collection-wide field access is not supported on ARRAY<OBJECT>.
SELECT array(object('a', 1)).a;

-- ASSERT ERROR: missing fields and non-string extraction keys are rejected.
SELECT object('a', 1).missing;
SELECT object('a', 1)[0];

-- Field names are case-sensitive under the case-sensitive resolver.
SET spark.sql.caseSensitive=true;
SELECT object('A', 1, 'a', 2).A, object('A', 1, 'a', 2).a;
-- ASSERT ERROR: differently cased field is not found.
SELECT object('a', 1).A;

-- ASSERT: STRUCT field access is unchanged.
SET spark.sql.caseSensitive=false;
SELECT named_struct('a', 1, 'b', 'x').B;

-- Collation coercion through OBJECT field access.
SELECT object('s', 'A' COLLATE UTF8_LCASE).s = 'a';
-- ASSERT: an attribute keeps its own collation next to attributes without one.
SELECT object('n', 1, 's', 'A' COLLATE UTF8_LCASE).s = 'a';
SELECT object('n', 1, 's', CAST('A' AS STRING COLLATE UTF8_LCASE)).s = ('a' COLLATE UNICODE);
SELECT o.s = 'a', o.s IN ('a', 'b'), concat(o.s, 'x')
  FROM (SELECT object('s', CAST('A' AS STRING COLLATE UTF8_LCASE)) AS o);
SELECT o.s = ('a' COLLATE UNICODE)
  FROM (SELECT object('s', CAST('A' AS STRING COLLATE UTF8_LCASE)) AS o);
-- ASSERT ERROR: indeterminate collation between two differently collated columns.
SELECT o.s = c
  FROM (SELECT object('s', CAST('A' AS STRING COLLATE UTF8_LCASE)) AS o,
               CAST('a' AS STRING COLLATE UNICODE) AS c);
-- ASSERT: collation carries through array element, element_at and coalesce reads.
SELECT arr[0].s = 'a', element_at(arr, 1).s = 'a', coalesce(arr[0], arr[0]).s = 'a'
  FROM (SELECT array(object('s', CAST('A' AS STRING COLLATE UTF8_LCASE))) AS arr);

-- ASSERT ERROR: combining whole OBJECT values with different collations reports the operator mismatch.
SELECT coalesce(object('s', CAST('A' AS STRING COLLATE UTF8_LCASE)), object('s', 'x'));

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
