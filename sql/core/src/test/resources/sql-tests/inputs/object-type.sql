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

-- ASSERT: OBJECT casts to STRING like a STRUCT.
SELECT CAST(object('a', 1, 'b', 'x') AS STRING);
SELECT CAST(object('n', object('x', 1), 'v', CAST(NULL AS STRING)) AS STRING);
SELECT CAST(object() AS STRING);
SELECT CAST(CAST(NULL AS OBJECT<a INT>) AS STRING);

-- ASSERT: to_json writes an OBJECT like a STRUCT, at any depth.
SELECT to_json(object('a', 1, 'b', 'x'));
SELECT to_json(object(
  'o', object('x', 1),
  'a', array(object('x', 2)),
  'm', map('k', object('x', 3)),
  's', named_struct('o', object('x', 4))));
SELECT to_json(object('e', object(), 'n', CAST(NULL AS OBJECT<x INT>)));
SELECT to_json(object('a', 1, 'n', CAST(NULL AS INT)), map('ignoreNullFields', 'false'));
SELECT to_json(array(object('x', 1), object('x', 2)));
SELECT to_json(map('k', object('x', 1)));
SELECT to_json(CAST(NULL AS OBJECT<a INT>));

-- ASSERT: from_json reads an OBJECT by attribute name.
SELECT from_json('{"b":"x","a":1,"c":true}', 'OBJECT<a INT, b STRING>');
SELECT from_json('{"a":1}', 'OBJECT<a INT, b STRING>');
SELECT from_json('{"n":{"x":1}}', 'OBJECT<n OBJECT<x INT>>');
SELECT from_json('[{"x":1},{"x":2}]', 'ARRAY<OBJECT<x INT>>');
SELECT from_json('{"x":1}', 'ARRAY<OBJECT<x INT>>');
SELECT from_json('{"k":{"x":1}}', 'MAP<STRING, OBJECT<x INT>>');
SELECT from_json('{"d":"31/12/2026"}', 'OBJECT<d DATE>', map('dateFormat', 'dd/MM/yyyy'));
SELECT from_json(CAST(NULL AS STRING), 'OBJECT<a INT>');
SELECT typeof(from_json(to_json(object('a', 1)), 'OBJECT<a INT>'));

-- ASSERT: malformed input follows the parse mode, and the corrupt record column is filled.
SELECT from_json('{', 'OBJECT<a INT>');
SELECT from_json('{"a":"x"}', 'OBJECT<a INT, _corrupt_record STRING>');
SELECT from_json('{"a":1}', 'OBJECT<_corrupt_record STRING, a INT>');
-- ASSERT ERROR: FAILFAST rejects malformed input.
SELECT from_json('{', 'OBJECT<a INT>', map('mode', 'FAILFAST'));
-- ASSERT ERROR: the corrupt record column must be a nullable STRING.
SELECT from_json('{', 'OBJECT<a INT, _corrupt_record INT>');

-- ASSERT ERROR: a STRING does not cast to an OBJECT.
SELECT CAST('{"a":1}' AS OBJECT<a INT>);
