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

-- OBJECT_APPEND appends new attributes and updates existing attributes in place.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SELECT object_append(object('a', 1, 'b', 'x'), 'c', 2L);
SELECT typeof(object_append(object('a', 1, 'b', 'x'), concat('C', 'amel'), 2.0));
SELECT object_append(object(), 'a', 1);
SELECT typeof(object_append(object(), 'a', CAST(NULL AS INT)));
SELECT object_append(object('a', 1, 'nested', object('x', 2)), 'b', CAST(NULL AS STRING));
SELECT object_append(CAST(NULL AS OBJECT<a INT, b STRING>), 'c', 3);
SELECT object_append(object('a', 1, 'b', 'x'), 'A', 9L, true);
SELECT typeof(object_append(object('a', 1, 'b', 'x'), 'A', 9L, true));
SELECT object_append(object('a', 1, 'b', 'x'), 'a', CAST(NULL AS INT), true);
SELECT typeof(object_append(
  CAST(NULL AS OBJECT<a INT NOT NULL, b STRING>), 'a', 9, true));
SELECT object_append(object('Camel', 1, 'tail', 2), 'camel', 3, true);
SELECT object_append(object('n', object('x', 1)), 'n', object('x', CAST(NULL AS INT)), true);
SELECT object_append(object('n', object('x', CAST(NULL AS INT))), 'n', object('x', 1), true);
SELECT object_append(object('n', array(1)), 'n', array(CAST(NULL AS INT)), true);
SELECT object_append(object('n', array(1)), 'n', array(2L, NULL), true);
SELECT object_append(object(), 'a', id) FROM range(2) GROUP BY ROLLUP(id) ORDER BY id;
SELECT object_append(object('x', id), 'b', 1) FROM range(2) GROUP BY ROLLUP(id) ORDER BY id;
SELECT object_append(object(), 's', s) FROM VALUES ('q') t(s) GROUP BY ROLLUP(s) ORDER BY s;

-- ASSERT ERROR: existing attributes require updateFlag=true.
SELECT object_append(object('a', 1), 'a', 2);
SELECT object_append(object('a', 1), 'a', 2, false);

-- ASSERT ERROR: replacement values must cast to the existing attribute type.
SELECT object_append(object('a', 1), 'a', array(2), true);

-- ASSERT ERROR: exactly three or four arguments are required.
SELECT object_append(object('a', 1), 'b');
SELECT object_append(object('a', 1), 'b', 2, false, true);

-- ASSERT ERROR: the first argument must be OBJECT.
SELECT object_append(named_struct('a', 1), 'b', 2);

-- ASSERT ERROR: keys must be non-null, nonempty foldable strings.
SELECT object_append(object('a', 1), k, 2) FROM VALUES ('b') AS t(k);
SELECT object_append(object('a', 1), NULL, 2);
SELECT object_append(object('a', 1), '', 2);
SELECT object_append(object('a', 1), 1, 2);

-- ASSERT ERROR: updateFlag must be a non-null foldable BOOLEAN.
SELECT object_append(object('a', 1), 'a', 2, f) FROM VALUES (true) AS t(f);
SELECT object_append(object('a', 1), 'a', 2, NULL);
SELECT object_append(object('a', 1), 'a', 2, 1);
SELECT object_append(object('a', 1), 'a', 2, rand() > 0.5);

SET spark.sql.caseSensitive=true;
SELECT object_append(object('Camel', 1), 'camel', 2, true);
SELECT object_append(object('Camel', 1), 'Camel', 2, true);

-- ASSERT ERROR: OBJECT_APPEND is feature gated even when its input is not OBJECT.
SET spark.sql.objectType.enabled=false;
SELECT object_append(named_struct('a', 1), 'b', 2);
