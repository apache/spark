--SET spark.sql.objectType.enabled=true
--SET spark.sql.caseSensitive=false
--SET spark.sql.ansi.enabled=true
--SET spark.sql.planChangeValidation=true
--SET spark.sql.catalog.testcat=org.apache.spark.sql.connector.catalog.InMemoryTableCatalog

-- Scalar SQL functions that return an OBJECT. The assignment rules of RETURNS are in
-- object-type.sql.

CREATE TABLE testcat.obj_t (
  id INT COMMENT 'the id', n INT, nn INT NOT NULL, o OBJECT<a INT COMMENT 'attr', b STRING>)
  USING foo;
INSERT INTO testcat.obj_t VALUES (1, 5, 7, object('a', 10, 'b', 'x'));
INSERT INTO testcat.obj_t VALUES (2, NULL, 8, object('a', 20, 'b', NULL));
INSERT INTO testcat.obj_t VALUES (3, 6, 9, NULL);

-- Temporary and persistent functions, and their replacement.
CREATE TEMPORARY FUNCTION obj_temp(x INT, y STRING)
  RETURNS OBJECT<a INT, b STRING> RETURN object('a', x, 'b', y);
SELECT obj_temp(1, 'x'), obj_temp(NULL, NULL);
CREATE OR REPLACE TEMPORARY FUNCTION obj_temp(x INT, y STRING)
  RETURNS OBJECT<a BIGINT, b STRING> RETURN object('a', x, 'b', y);
SELECT typeof(obj_temp(1, 'x'));
CREATE FUNCTION obj_make(x INT, y STRING)
  RETURNS OBJECT<a INT> RETURN object('a', x);
SELECT obj_make(1, 'x');
CREATE OR REPLACE FUNCTION obj_make(x INT, y STRING)
  RETURNS OBJECT<a INT, b STRING> RETURN object('a', x, 'b', y);
SELECT obj_make(1, 'x'), typeof(obj_make(1, 'x'));
SHOW USER FUNCTIONS LIKE 'obj_*';

-- The catalog keeps the names, NOT NULL, comments, collations and nested types of the return type.
CREATE FUNCTION obj_names()
  RETURNS OBJECT<a INT NOT NULL COMMENT 'it''s a', `b c` STRING, `x``y` INT, MixedCase INT,
    `<` INT, `select` STRING COLLATE UTF8_LCASE>
  RETURN object('a', 1, 'b c', 'q', 'x`y', 2, 'MixedCase', 3, '<', 4, 'select', 'S');
DESCRIBE FUNCTION obj_names;
SELECT obj_names();
SELECT obj_names().`b c`, obj_names().`x``y`, obj_names().mixedcase, obj_names().`<`,
  obj_names().`select` = 's';
CREATE FUNCTION obj_nested()
  RETURNS OBJECT<a ARRAY<OBJECT<x INT>>, m MAP<STRING, OBJECT<x INT>>, s STRUCT<o: OBJECT<x INT>>,
    o OBJECT<x INT, e OBJECT<>>>
  RETURN object('a', array(object('x', 1)), 'm', map('k', object('x', 2)),
    's', named_struct('o', object('x', 3)), 'o', object('x', 4, 'e', object()));
DESCRIBE FUNCTION obj_nested;
SELECT obj_nested();
SELECT obj_nested().a[0].x, obj_nested().m['k'].x, obj_nested().s.o.x, obj_nested().o.x;
CREATE FUNCTION obj_empty() RETURNS OBJECT<> RETURN object();
DESCRIBE FUNCTION obj_empty;
SELECT obj_empty(), typeof(obj_empty()), obj_empty() IS NULL;
CREATE FUNCTION obj_array() RETURNS ARRAY<OBJECT<a INT>> RETURN array(object('a', 1), NULL);
SELECT obj_array(), obj_array()[0].a, transform(obj_array(), e -> e.a);

-- Without RETURNS the type comes from the body.
CREATE FUNCTION obj_infer(x INT) RETURN object('a', x, 'b', 'k');
CREATE TEMPORARY FUNCTION obj_infer_temp(x INT) RETURN object('a', x, 'b', 'k');
DESCRIBE FUNCTION obj_infer;
SELECT obj_infer(1), obj_infer_temp(1);
-- ASSERT: this inferred type is the type that the text describes.
SELECT coalesce(obj_infer_temp(1), CAST(NULL AS OBJECT<a INT, b STRING NOT NULL>));

-- Forms of the body.
CREATE FUNCTION obj_same(o OBJECT<a INT, b STRING>) RETURNS OBJECT<a INT, b STRING> RETURN o;
SELECT obj_same(object('A', 1, 'B', 'x')), obj_same(NULL);
CREATE FUNCTION obj_null() RETURNS OBJECT<a INT> RETURN NULL;
SELECT obj_null(), obj_null().a, obj_null() IS NULL;
CREATE FUNCTION obj_lookup(i INT) RETURNS OBJECT<a INT, b STRING>
  RETURN (SELECT o FROM testcat.obj_t WHERE id = i);
SELECT obj_lookup(1), obj_lookup(3), obj_lookup(99);
SELECT id, obj_lookup(id).a FROM testcat.obj_t ORDER BY id;
CREATE FUNCTION obj_last(i INT) RETURNS OBJECT<a INT, b STRING>
  RETURN SELECT max_by(o, id) FROM testcat.obj_t WHERE id <= i;
SELECT id, obj_last(id) FROM testcat.obj_t ORDER BY id;
CREATE FUNCTION obj_positive(x INT) RETURNS OBJECT<a INT>
  RETURN CASE WHEN x > 0 THEN object('a', x) END;
SELECT obj_positive(5), obj_positive(-5);
CREATE FUNCTION obj_call(x INT) RETURNS OBJECT<a BIGINT, b STRING> RETURN obj_make(x, 'n');
SELECT id, obj_call(id) FROM testcat.obj_t ORDER BY id;
CREATE FUNCTION obj_variant(s STRING) RETURNS OBJECT<a INT, b STRING>
  RETURN CAST(parse_json(s) AS OBJECT<a INT, b STRING>);
SELECT obj_variant('{"b":"z","a":1}'), obj_variant('{"a":1}'), obj_variant(NULL);
CREATE FUNCTION obj_json(s STRING) RETURNS OBJECT<a INT, b STRING>
  RETURN from_json(s, 'OBJECT<a INT, b STRING>');
SELECT obj_json('{"b":"z","a":1}'), obj_json('{"a":1}'), obj_json(NULL);
CREATE FUNCTION obj_add(o OBJECT<a INT, b STRING>, x INT) RETURNS OBJECT<a INT, b STRING, c INT>
  RETURN object_append(o, 'c', x);
CREATE FUNCTION obj_pick(o OBJECT<a INT, b STRING>) RETURNS OBJECT<b STRING>
  RETURN object_pick(o, 'b');
SELECT id, obj_add(o, n), obj_pick(o) FROM testcat.obj_t ORDER BY id;

-- ASSERT: a value built from a parameter has the same type as one built from an expression.
CREATE FUNCTION obj_abs(x INT) RETURNS OBJECT<a INT>
  RETURN CASE WHEN x > 0 THEN object('a', x) ELSE object('a', -x) END;
SELECT obj_abs(5), obj_abs(-5), obj_abs(NULL);
CREATE FUNCTION obj_abs_nested(x INT) RETURNS OBJECT<s STRUCT<f: INT>>
  RETURN CASE WHEN x > 0 THEN object('s', named_struct('f', x))
    ELSE object('s', named_struct('f', -x)) END;
SELECT id, obj_abs_nested(id - 2) FROM testcat.obj_t ORDER BY id;
CREATE FUNCTION obj_pair(x INT) RETURNS ARRAY<OBJECT<a INT>>
  RETURN array(object('a', x), object('a', x + 1));
SELECT id, obj_pair(id), obj_pair(n) FROM testcat.obj_t ORDER BY id;
CREATE FUNCTION obj_default(x INT, o OBJECT<a INT>) RETURNS OBJECT<a INT>
  RETURN coalesce(o, object('a', x));
SELECT id, obj_default(n, NULL), obj_default(n, object('a', id)) FROM testcat.obj_t ORDER BY id;
CREATE FUNCTION obj_one(x INT) RETURNS OBJECT<a INT> RETURN object('a', x);
CREATE FUNCTION obj_choose(x INT, o OBJECT<a INT>) RETURNS OBJECT<a INT>
  RETURN if(x > 5, obj_one(x), o);
SELECT id, obj_choose(n, obj_one(id)) FROM testcat.obj_t ORDER BY id;

-- ASSERT: the comment of a column that is an argument does not change the type of the result.
SELECT id, obj_one(id), obj_one(n), obj_one(nn) FROM testcat.obj_t ORDER BY id;
SELECT id, CASE WHEN id > 1 THEN obj_one(id) ELSE obj_one(id - 1) END,
  array(obj_one(id), obj_one(n)) FROM testcat.obj_t ORDER BY id;
SELECT obj_one(id) AS r FROM testcat.obj_t WHERE id = 1
  UNION ALL SELECT obj_one(n) FROM testcat.obj_t WHERE id = 3;
SELECT collect_list(obj_one(id)), max_by(obj_one(id), id) FROM testcat.obj_t WHERE id = 1;
SELECT max_by(object('a', CAST(id AS INT)), id) FROM testcat.obj_t;
SELECT max_by(object('s', named_struct('f', CAST(id AS INT))), id) FROM testcat.obj_t;
SELECT array(object('s', named_struct('f', id)), object('s', named_struct('f', n)))
  FROM testcat.obj_t WHERE id = 1;

-- Uses of the result.
SELECT id, obj_same(o).a, obj_same(o).B FROM testcat.obj_t ORDER BY id;
SELECT id FROM testcat.obj_t WHERE obj_same(o).a = 10;
SELECT id FROM testcat.obj_t WHERE obj_same(o) = object('a', 10, 'b', 'x');
SELECT id, obj_same(o) IS NULL, obj_same(o) <=> o, obj_same(o) = obj_make(20, NULL)
  FROM testcat.obj_t ORDER BY id;
SELECT l.id, r.id FROM testcat.obj_t l JOIN testcat.obj_t r ON obj_same(l.o).a = r.o.a + 10;
SELECT l.id, r.id FROM testcat.obj_t l JOIN testcat.obj_t r ON obj_one(l.id) = obj_one(r.n - 4)
  ORDER BY l.id;
SELECT to_json(obj_make(1, 'x')), CAST(obj_make(1, 'x') AS STRING),
  CAST(to_variant_object(obj_make(1, 'x')) AS STRING);
SELECT obj_same(obj_same(o)), named_struct('o', obj_same(o)) FROM testcat.obj_t WHERE id = 1;
SELECT count(obj_same(o)), max(obj_same(o).a), obj_same(max_by(o, a.id)) FROM testcat.obj_t AS a
  WHERE a.id < 3;
SELECT id, obj_same(first(o)).a FROM testcat.obj_t GROUP BY id HAVING obj_same(first(o)).a > 10;
SELECT transform(array(1, 2), i -> obj_make(1, 'x').a + i);
-- ASSERT ERROR: a lambda variable cannot be an argument, as for every SQL function.
SELECT transform(array(1, 2), i -> obj_make(i, 'x'));

-- Views and CTEs.
CREATE VIEW obj_v AS SELECT id, obj_same(o) AS r FROM testcat.obj_t;
SELECT id, r, r.a FROM obj_v ORDER BY id;
CREATE TEMPORARY VIEW obj_tv AS SELECT id, obj_temp(id, 'q') AS r FROM testcat.obj_t;
SELECT id, r, r.b FROM obj_tv ORDER BY id;
WITH c AS (SELECT id, obj_same(o) AS r FROM testcat.obj_t)
  SELECT id, r.b, obj_same(r) FROM c ORDER BY id;

-- NOT NULL attributes of the return type.
CREATE FUNCTION obj_nn(x INT) RETURNS OBJECT<a INT NOT NULL> RETURN object('a', coalesce(x, 0));
SELECT id, obj_nn(n), obj_nn(n).a FROM testcat.obj_t ORDER BY id;
CREATE FUNCTION obj_nn_null(x INT) RETURNS OBJECT<a INT NOT NULL>
  RETURN CASE WHEN x > 0 THEN object('a', 1) END;
SELECT obj_nn_null(1), obj_nn_null(-1), obj_nn_null(-1).a;
CREATE FUNCTION obj_nn_param(o OBJECT<a INT NOT NULL>) RETURNS OBJECT<a INT NOT NULL> RETURN o;
SELECT obj_nn_param(object('a', 1)), obj_nn_param(NULL);
-- A value that can be NULL is assigned to a NOT NULL attribute.
CREATE FUNCTION obj_nn_check(x INT) RETURNS OBJECT<a INT NOT NULL> RETURN object('a', x);
SELECT id, obj_nn_check(n), obj_nn_param(object('a', n)) FROM testcat.obj_t
  WHERE id <> 2 ORDER BY id;
-- ASSERT ERROR: an actual NULL is not.
SELECT obj_nn_check(n) FROM testcat.obj_t WHERE id = 2;
SELECT obj_nn_param(object('a', n)) FROM testcat.obj_t WHERE id = 2;
-- ASSERT: the type of the result does not follow the nullability of the argument.
SELECT array(obj_one(1), obj_one(if(n > 0 OR 1 = 1, 5, NULL)), obj_one(nn), obj_one(n))
  FROM testcat.obj_t WHERE id = 1;
SELECT CASE WHEN l.id > 0 THEN obj_one(r.nn) ELSE obj_one(l.n) END
  FROM testcat.obj_t l LEFT JOIN testcat.obj_t r ON l.id = r.id WHERE r.nn > 8;

-- The function resolves its body and RETURNS type under the case sensitivity of its creation;
-- the caller reads the attributes of its result under its own setting.
CREATE FUNCTION obj_case(x INT) RETURNS OBJECT<A INT> RETURN object('a', x);
CREATE TEMPORARY FUNCTION obj_case_temp(x INT) RETURNS OBJECT<A BIGINT> RETURN object('a', x);
SET spark.sql.caseSensitive=true;
SELECT obj_case(1), obj_case(1).A;
SELECT obj_case_temp(1), obj_case_temp(1).A;
SELECT id, obj_case_temp(n), obj_case(n) FROM testcat.obj_t ORDER BY id;
-- ASSERT ERROR: the caller reads an attribute under its own setting.
SELECT obj_case(1).a;
CREATE FUNCTION obj_two_cases() RETURNS OBJECT<a INT, A INT> RETURN object('a', 1, 'A', 2);
SELECT obj_two_cases().a, obj_two_cases().A;
SET spark.sql.caseSensitive=false;
SELECT obj_two_cases();
DESCRIBE FUNCTION obj_two_cases;
-- ASSERT ERROR: the name is ambiguous for this caller.
SELECT obj_two_cases().a;

-- The function keeps the ANSI mode of its creation.
CREATE FUNCTION obj_ansi(x STRING) RETURNS OBJECT<a INT> RETURN object('a', x);
SET spark.sql.ansi.enabled=false;
CREATE FUNCTION obj_non_ansi(x STRING) RETURNS OBJECT<a INT> RETURN object('a', x);
SELECT obj_non_ansi('x'), obj_non_ansi('5');
-- ASSERT ERROR: the string is not a number.
SELECT obj_ansi('x');
SET spark.sql.ansi.enabled=true;
SELECT obj_non_ansi('x');

-- A table function that returns an OBJECT column.
CREATE FUNCTION obj_rows(i INT) RETURNS TABLE(id INT, o OBJECT<a INT, b STRING>)
  RETURN SELECT id, o FROM testcat.obj_t WHERE id <= i;
SELECT id, o, o.a FROM obj_rows(2) ORDER BY id;

-- The OBJECT type is disabled after the functions were created. obj_unused and obj_unused_rows were
-- never called, so the session has not cached them. This covers only a setting of false: while the
-- setting has no value, functions that are temporary or cached still work.
CREATE FUNCTION obj_unused() RETURNS OBJECT<a INT> RETURN object('a', 1);
CREATE FUNCTION obj_unused_rows() RETURNS TABLE(o OBJECT<a INT>) RETURN SELECT object('a', 1);
SET spark.sql.objectType.enabled=false;
-- ASSERT ERROR: the error names the setting and does not call the function corrupted.
SELECT obj_make(1, 'x');
SELECT obj_temp(1, 'x');
SELECT obj_unused();
SELECT * FROM obj_unused_rows();
DESCRIBE FUNCTION obj_make;
DESCRIBE FUNCTION obj_temp;
DESCRIBE FUNCTION obj_unused;
CREATE OR REPLACE FUNCTION obj_unused() RETURNS INT RETURN 1;
CREATE FUNCTION obj_disabled() RETURNS OBJECT<a INT> RETURN NULL;
-- ASSERT: the functions can still be listed and dropped.
SHOW USER FUNCTIONS LIKE 'obj_unused';
DROP FUNCTION obj_unused;
DROP FUNCTION obj_unused_rows;
SET spark.sql.objectType.enabled=true;
SELECT obj_make(1, 'x'), obj_temp(1, 'x');

DROP VIEW obj_v;
DROP VIEW obj_tv;
DROP TEMPORARY FUNCTION obj_temp;
DROP TEMPORARY FUNCTION obj_infer_temp;
DROP TEMPORARY FUNCTION obj_case_temp;
DROP FUNCTION obj_make;
DROP FUNCTION obj_names;
DROP FUNCTION obj_nested;
DROP FUNCTION obj_empty;
DROP FUNCTION obj_array;
DROP FUNCTION obj_infer;
DROP FUNCTION obj_same;
DROP FUNCTION obj_null;
DROP FUNCTION obj_lookup;
DROP FUNCTION obj_last;
DROP FUNCTION obj_positive;
DROP FUNCTION obj_call;
DROP FUNCTION obj_variant;
DROP FUNCTION obj_json;
DROP FUNCTION obj_add;
DROP FUNCTION obj_pick;
DROP FUNCTION obj_abs;
DROP FUNCTION obj_abs_nested;
DROP FUNCTION obj_pair;
DROP FUNCTION obj_default;
DROP FUNCTION obj_one;
DROP FUNCTION obj_choose;
DROP FUNCTION obj_nn;
DROP FUNCTION obj_nn_null;
DROP FUNCTION obj_nn_param;
DROP FUNCTION obj_nn_check;
DROP FUNCTION obj_case;
DROP FUNCTION obj_two_cases;
DROP FUNCTION obj_ansi;
DROP FUNCTION obj_non_ansi;
DROP FUNCTION obj_rows;
SHOW USER FUNCTIONS LIKE 'obj_*';
DROP TABLE testcat.obj_t;
