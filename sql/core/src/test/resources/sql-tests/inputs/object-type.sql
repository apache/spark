--SET spark.sql.objectType.enabled=true
--SET spark.sql.caseSensitive=false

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
