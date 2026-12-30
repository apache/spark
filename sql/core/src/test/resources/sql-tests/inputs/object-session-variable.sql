-- Session variables of type OBJECT (SPARK-62181).
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;

-- A declared type, NULL defaults and assignments.
DECLARE OR REPLACE VARIABLE object_explicit OBJECT<a BIGINT, nested OBJECT<x BIGINT>>
  DEFAULT object('a', 1, 'nested', object('x', 2));
SELECT typeof(object_explicit), session.object_explicit.a,
  typeof(system.session.object_explicit.nested), object_explicit.nested.x;
DECLARE OR REPLACE VARIABLE object_typed_null OBJECT<a BIGINT>;
SELECT typeof(object_typed_null), object_typed_null IS NULL;
SET VARIABLE object_typed_null = object('a', 1);
SELECT typeof(object_typed_null), object_typed_null.a;
SET VARIABLE object_typed_null = object('a', CAST(NULL AS INT));
SELECT object_typed_null IS NULL, object_typed_null.a IS NULL;
SET VARIABLE object_typed_null = NULL;
SELECT typeof(object_typed_null), object_typed_null IS NULL;
DECLARE OR REPLACE VARIABLE object_default_null OBJECT<a BIGINT> DEFAULT NULL;
SELECT typeof(object_default_null), object_default_null IS NULL;
DECLARE OR REPLACE VARIABLE object_resolved_null OBJECT<a BIGINT> DEFAULT IF(true, NULL, NULL);
SELECT typeof(object_resolved_null), object_resolved_null IS NULL;
DECLARE OR REPLACE VARIABLE object_empty OBJECT<> DEFAULT object();
SELECT typeof(object_empty), object_empty IS NULL;

-- A type that comes from the default.
DECLARE OR REPLACE VARIABLE object_inferred = object(
  'outer', object('x', 1), 'empty', object(), 'nullable', object('x', CAST(NULL AS INT)));
SELECT typeof(object_inferred.outer), typeof(object_inferred.empty),
  object_inferred.nullable IS NOT NULL, object_inferred.nullable.x IS NULL;
-- All attributes of such a type are nullable.
SET VARIABLE object_inferred = object('outer', object('x', NULL), 'empty', NULL, 'nullable', NULL);
SELECT object_inferred.outer.x IS NULL, object_inferred.empty IS NULL, object_inferred['nullable'];

-- NOT NULL attributes of a declared type reject only an actual NULL.
DECLARE OR REPLACE VARIABLE object_not_null OBJECT<a BIGINT NOT NULL, o OBJECT<b INT NOT NULL>>
  DEFAULT object('a', nullif(1, 2), 'o', NULL);
SELECT object_not_null;
SET VARIABLE object_not_null = object('a', nullif(2, 1), 'o', object('b', nullif(2, 1)));
SELECT object_not_null;
SET VARIABLE object_not_null = (SELECT object('a', id, 'o', object('b', nullif(3, id)))
  FROM range(1));
SELECT object_not_null;
SET VARIABLE object_not_null = NULL;
SELECT object_not_null IS NULL;
EXECUTE IMMEDIATE 'SELECT object(''a'', nullif(4, 1), ''o'', NULL)' INTO object_not_null;
SELECT object_not_null;
-- ASSERT ERROR: an actual NULL, also one that a conversion returns.
DECLARE OR REPLACE VARIABLE object_rejected OBJECT<a INT NOT NULL>
  DEFAULT object('a', nullif(1, 1));
SET VARIABLE object_not_null = object('a', nullif(1, 1), 'o', NULL);
SET VARIABLE object_not_null = object('a', 1, 'o', object('b', nullif(1, 1)));
SET VARIABLE object_not_null = (SELECT object('a', nullif(id, 0), 'o', NULL) FROM range(1));
EXECUTE IMMEDIATE 'SELECT object(''a'', nullif(1, 1), ''o'', NULL)' INTO object_not_null;
DECLARE OR REPLACE VARIABLE object_rejected OBJECT<a INTERVAL NOT NULL> DEFAULT object('a', 'x');
-- The failed statements do not change the variable.
SELECT object_not_null;
SELECT object_rejected;

-- SET VARIABLE from a query, with several targets, and with DEFAULT.
DECLARE OR REPLACE VARIABLE object_multi_a OBJECT<a BIGINT> DEFAULT object('a', 0);
DECLARE OR REPLACE VARIABLE object_multi_b OBJECT<b STRING> DEFAULT object('b', 'old');
SET VARIABLE object_multi_a = object('a', 1), object_multi_b = object('b', 'new');
SELECT object_multi_a.a, object_multi_b.b;
SET VARIABLE object_multi_a = IF(true, object('a', 5), object('a', 6));
SELECT object_multi_a.a;
SET VARIABLE (object_multi_a, object_multi_b) =
  (SELECT object('A', max(id)), object('b', 'query') FROM range(3));
SELECT object_multi_a.a, object_multi_b.b;
SET VARIABLE object_multi_a = DEFAULT;
SELECT object_multi_a.a;
SET VARIABLE object_multi_a = (SELECT object('a', id) FROM range(3) WHERE id > 5);
SELECT object_multi_a IS NULL;

-- OR REPLACE can change the type.
DECLARE OR REPLACE VARIABLE object_replace OBJECT<a INT> DEFAULT object('a', 1);
DECLARE OR REPLACE VARIABLE object_replace OBJECT<b STRING> DEFAULT object('b', 'x');
SELECT typeof(object_replace), object_replace.b;

-- Variables in queries, as parameters, and in a temporary view.
SET VARIABLE object_multi_a = object('a', 1);
SELECT id FROM range(3) WHERE object('a', id) = object_multi_a;
SELECT object_multi_a, count(*) FROM range(3) GROUP BY object_multi_a;
EXECUTE IMMEDIATE 'SELECT typeof(?), ?.a' USING object_explicit, object_explicit;
CREATE OR REPLACE TEMPORARY VIEW object_variable_view AS SELECT object_multi_a AS o;
SET VARIABLE object_multi_a = object('a', 2);
SELECT typeof(o), o.a FROM object_variable_view;
DROP VIEW object_variable_view;

-- Attribute names must match in the same order, and OBJECT and STRUCT do not mix.
DECLARE OR REPLACE VARIABLE object_target OBJECT<a BIGINT, b STRING>
  DEFAULT object('a', 0, 'b', 'ok');
SET VARIABLE object_target = object('b', 'bad', 'a', 1);
SET VARIABLE object_target = object('renamed', 1, 'b', 'bad');
SET VARIABLE object_target = object('a', 1);
SET VARIABLE object_target = object('a', array(1), 'b', 'bad');
SET VARIABLE object_target = named_struct('a', 1, 'b', 'bad');
DECLARE OR REPLACE VARIABLE struct_target STRUCT<a: BIGINT> = named_struct('a', 0);
SET VARIABLE struct_target = object('a', 1);
DECLARE OR REPLACE VARIABLE object_rejected OBJECT<a BIGINT, b STRING>
  DEFAULT object('b', 'bad', 'a', 1);
DECLARE OR REPLACE VARIABLE object_rejected OBJECT<a BIGINT> DEFAULT named_struct('a', 1);
SET spark.sql.caseSensitive=true;
SET VARIABLE object_target = object('A', 1, 'b', 'bad');
SET spark.sql.caseSensitive=false;
SET VARIABLE object_target = object('A', 1, 'B', 'good');
SELECT typeof(object_target), object_target.a, object_target.b;

-- The feature is disabled.
SET spark.sql.objectType.enabled=false;
DECLARE OR REPLACE VARIABLE object_rejected OBJECT<a INT>;
DECLARE OR REPLACE VARIABLE object_rejected = object('a', 1);
-- The type of an existing variable can still be used.
DECLARE OR REPLACE VARIABLE object_copy = object_explicit;
SELECT object_copy.a, object_copy.nested.x;
DROP TEMPORARY VARIABLE object_copy;
DECLARE OR REPLACE VARIABLE scalar_enabled INT DEFAULT 1;
SET VARIABLE scalar_enabled = 2;
SELECT scalar_enabled;
DROP TEMPORARY VARIABLE scalar_enabled;
SET spark.sql.objectType.enabled=true;

DROP TEMPORARY VARIABLE object_explicit;
DROP TEMPORARY VARIABLE object_typed_null;
DROP TEMPORARY VARIABLE object_default_null;
DROP TEMPORARY VARIABLE object_resolved_null;
DROP TEMPORARY VARIABLE object_empty;
DROP TEMPORARY VARIABLE object_inferred;
DROP TEMPORARY VARIABLE object_not_null;
DROP TEMPORARY VARIABLE object_multi_a;
DROP TEMPORARY VARIABLE object_multi_b;
DROP TEMPORARY VARIABLE object_replace;
DROP TEMPORARY VARIABLE object_target;
DROP TEMPORARY VARIABLE struct_target;
