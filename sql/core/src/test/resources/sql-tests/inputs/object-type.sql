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
SELECT object_append(object(), 'n', array(id)) FROM range(2) GROUP BY ROLLUP(id) ORDER BY id;
SELECT object_append(object('n', array(1)), 'n', array(id), true) FROM range(2)
  GROUP BY ROLLUP(id) ORDER BY id;
SELECT object_append(object('s', named_struct('x', 1)), 's', named_struct('x', id), true)
  FROM range(2) GROUP BY ROLLUP(id) ORDER BY id;
-- Without grouping sets, an update keeps the declared element nullability.
SELECT object('n', array(1)) UNION ALL
  SELECT object_append(object('n', array(1)), 'n', array(2L), true);
-- ASSERT ERROR: the value cannot be cast to the attribute type.
SELECT object_append(object('s', named_struct('x', 1)), 's', named_struct('x', array(1)), true);

-- ASSERT ERROR: an update cast follows ANSI mode.
SET spark.sql.ansi.enabled=true;
SELECT object_append(object('a', 1), 'a', 'x', true);
SELECT object_append(object('a', 1), 'a', 3000000000L, true);
-- In LEGACY mode, the same casts return NULL and wrap around.
SET spark.sql.ansi.enabled=false;
SELECT object_append(object('a', 1), 'a', 'x', true);
SELECT object_append(object('a', 1), 'a', 3000000000L, true);
SELECT typeof(object_append(object('n', array(1)), 'n', array('2'), true));
SET spark.sql.ansi.enabled=true;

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
SELECT object_append(object('a', 1), 'b', 2, CAST(NULL AS BOOLEAN));
SELECT object_append(object('a', 1), 'a', 2, 1);
SELECT object_append(object('a', 1), 'a', 2, rand() > 0.5);

SET spark.sql.caseSensitive=true;
SELECT object_append(object('Camel', 1), 'camel', 2, true);
SELECT object_append(object('Camel', 1), 'Camel', 2, true);

-- ASSERT ERROR: OBJECT_APPEND is feature gated even when its input is not OBJECT.
SET spark.sql.objectType.enabled=false;
SELECT object_append(named_struct('a', 1), 'b', 2);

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

-- OBJECT_DELETE removes attributes and keeps the order of the others.
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
SELECT object_delete(object('a', 1, 'b', 'x', 'c', 2.5), 'b');
SELECT typeof(object_delete(object('a', 1, 'b', 'x', 'c', 2.5), 'b'));
SELECT object_delete(object('a', 1, 'b', 'x', 'c', 2.5), 'c', 'a');
SELECT object_delete(object('Camel', 1, 'b', 2), concat('CA', 'mel'));
SELECT object_delete(object('a', 1, 'n', object('a', 2, 'b', CAST(NULL AS INT))), 'a');
-- Removing all attributes gives an empty OBJECT, which is not NULL.
SELECT object_delete(object('a', 1), 'a') AS o, object_delete(object('a', 1), 'a') IS NULL;
SELECT typeof(object_delete(object('a', 1), 'a'));
SELECT object_delete(CAST(NULL AS OBJECT<a INT>), 'a');
SELECT object_delete(CAST(NULL AS OBJECT<a INT, b STRING>), 'b');
SELECT typeof(object_delete(CAST(NULL AS OBJECT<a INT NOT NULL, b STRING>), 'b'));
SELECT id, object_delete(IF(id = 1, NULL, object('a', id, 'b', id * 10)), 'a') FROM range(3)
  ORDER BY id;
SELECT object_delete(object('a', 1, 'b', 2), 'b').a;
-- With object_append, an attribute can move to the end or get another type.
SELECT object_append(object_delete(object('a', 1, 'b', 2), 'a'), 'a', 'x');
SELECT object_delete(object('a', 1, 'b', 2), 'a') = object_pick(object('a', 1, 'b', 2), 'b');
-- Attributes that ROLLUP makes nullable.
SELECT object_delete(object('x', id, 'y', 1), 'y') FROM range(2) GROUP BY ROLLUP(id) ORDER BY id;
SELECT object_delete(object('n', array(object('x', id)), 'y', 1), 'y') FROM range(2)
  GROUP BY ROLLUP(id) ORDER BY id;

-- ASSERT ERROR: at least one key is required.
SELECT object_delete(object('a', 1));

-- ASSERT ERROR: keys must resolve once, be unique, and be nonempty foldable strings.
SELECT object_delete(object('a', 1), 'missing');
SELECT object_delete(object('a', 1, 'b', 2), 'a', 'A');
SELECT object_delete(object('a', 1), k) FROM VALUES ('a') AS t(k);
SELECT object_delete(object('a', 1), NULL);
SELECT object_delete(object('a', 1), '');
SELECT object_delete(object('a', 1), 1);
-- ASSERT ERROR: a key names a top-level attribute, not a path.
SELECT object_delete(object('n', object('x', 1)), 'n.x');

-- ASSERT ERROR: the first argument must be OBJECT.
SELECT object_delete(named_struct('a', 1), 'a');
SELECT object_delete(NULL, 'a');

SET spark.sql.caseSensitive=true;
SELECT object_delete(object('A', 1, 'a', 2), 'a');
SELECT object_delete(object('A', 1, 'a', 2), 'a', 'A');
-- ASSERT ERROR: differently cased keys do not resolve in case-sensitive mode.
SELECT object_delete(object('a', 1), 'A');

-- ASSERT ERROR: OBJECT_DELETE is feature gated even when its input is not OBJECT.
SET spark.sql.objectType.enabled=false;
SELECT object_delete(named_struct('a', 1), 'a');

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

-- Ordering compares the attributes in order, like STRUCT fields (SPARK-62161).
SELECT object('a', 1) < object('a', 2);
SELECT object('a', 1) <= object('a', 2);
SELECT object('a', 1) > object('a', 2);
SELECT object('a', 1) >= object('a', 2);
SELECT o FROM (SELECT object('a', 1) AS o) ORDER BY o;
SELECT object('a', 1, 'b', 'z') < object('A', 2L, 'B', 'a'), object('a', 1) < NULL;
SELECT object('a', 2) BETWEEN object('a', 1) AND object('a', 3L);
SELECT IF(id = 0, NULL, object('a', a, 'b', b)) AS o
  FROM VALUES (1, 2, 'x'), (2, 1, NULL), (0, 0, ''), (3, 1, 'y'), (4, NULL, 'z') AS t(id, a, b)
  ORDER BY o;
SELECT IF(id = 0, NULL, object('a', a)) AS o
  FROM VALUES (1, 2), (0, 0), (2, NULL), (3, 1) AS t(id, a)
  ORDER BY o DESC NULLS FIRST LIMIT 3;
SELECT sort_array(l), sort_array(l, false), array_max(l), array_sort(l)
  FROM (SELECT array(object('a', 2), object('a', 1), object('a', 3)) AS l);
SELECT greatest(object('a', 1), object('a', 2)), least(object('a', 1), object('a', 2));
SELECT o, rank() OVER (ORDER BY o) FROM VALUES (object('a', 2)), (object('a', 1)) AS t(o);

-- ASSERT ERROR: ordering has the same rules for attribute names as equality.
SELECT object('a', 1) < object('b', 2);
SELECT object('a', 1, 'b', 2) < object('b', 2, 'a', 1);
SELECT object('a', 1) < named_struct('a', 2);

-- ASSERT ERROR: an OBJECT with an attribute that has no ordering has none either.
SELECT o FROM (SELECT object('m', map('k', 1)) AS o) ORDER BY o;
SELECT object('v', parse_json('1')) < object('v', parse_json('2'));

-- A CAST can make attributes nullable.
SELECT CAST(object('a', 1) AS OBJECT<a INT>) AS o;
SELECT CAST(array(object('a', 1)) AS ARRAY<OBJECT<a INT>>) AS l;
-- Explicit CAST between OBJECT types with the same attribute names in the same order.
SELECT CAST(object('a', 1) AS OBJECT<a BIGINT>);
SELECT CAST(CAST(NULL AS OBJECT<a INT>) AS OBJECT<a BIGINT>);
SELECT object('a', '1', 'O', object('b', 2.5)) :: OBJECT<A INT, o OBJECT<b STRING>>;
SELECT typeof(CAST(array(object('a', 1)) AS ARRAY<OBJECT<a STRING>>));
-- Explicit CAST between OBJECT types with the same attribute names in another order.
SELECT CAST(object('a', 1, 'b', 2) AS OBJECT<b INT, a INT>);
SELECT CAST(object('first', 'Ada', 'o', object('x', '3', 'y', CAST(NULL AS STRING)))
  AS OBJECT<o OBJECT<Y INT, x INT>, first STRING>);
SELECT CAST(CAST(NULL AS OBJECT<a INT, b INT>) AS OBJECT<b INT, a INT>);
-- ASSERT ERROR: other names or number of attributes, or no cast of an attribute.
SELECT CAST(object('a', 1) AS OBJECT<b INT>);
SELECT CAST(object('a', 1, 'b', 2) AS OBJECT<b INT, c INT>);
SELECT CAST(object('a', 1) AS OBJECT<a INT, b INT>);
SELECT CAST(object('a', true) AS OBJECT<a DATE>);
-- Explicit CAST between OBJECT and STRUCT: by position to a STRUCT, and by name to an OBJECT.
SELECT CAST(object('a', 1) AS STRUCT<a INT>);
SELECT CAST(object('a', '1', 'b', 2) AS STRUCT<b: INT, x: STRING>) AS s;
SELECT CAST(named_struct('a', 1) AS OBJECT<a INT>);
SELECT CAST(named_struct('a', '1', 'b', 2) AS OBJECT<b STRING, A INT>);
SELECT CAST(CAST(NULL AS STRUCT<a: INT, b: INT>) AS OBJECT<b INT, a INT>);
SELECT CAST(object('s', named_struct('x', '3', 'y', CAST(NULL AS STRING)), 'o', object('z', 4))
  AS OBJECT<o STRUCT<a: STRING>, s OBJECT<y INT, x INT>>);
SELECT typeof(CAST(array(named_struct('a', 1)) AS ARRAY<OBJECT<a STRING>>)),
  typeof(CAST(map('k', object('a', 1)) AS MAP<STRING, STRUCT<x: STRING>>));
-- ASSERT ERROR: other or repeated names, another number of fields, or no cast of a field.
SELECT CAST(named_struct('a', 1, 'b', 2) AS OBJECT<b INT, c INT>);
SELECT CAST(named_struct('a', 1, 'a', 2) AS OBJECT<a INT, b INT>);
SELECT CAST(named_struct('a', 1) AS OBJECT<a INT, b INT>);
SELECT CAST(named_struct('a', true) AS OBJECT<a DATE>);
SELECT CAST(object('a', 1, 'b', 2) AS STRUCT<a: INT>);
SELECT CAST(object('a', true) AS STRUCT<a: DATE>);
-- ASSERT ERROR: implicit casts between OBJECT and STRUCT.
SELECT coalesce(named_struct('a', 1), object('a', 1));
-- TRY_CAST pairs attributes as CAST does, and a nullable attribute that does not convert is NULL.
SELECT TRY_CAST(object('a', 1) AS OBJECT<a BIGINT>);
SELECT TRY_CAST(object('a', 1) AS STRUCT<a: INT>);
SELECT TRY_CAST(named_struct('a', 1) AS OBJECT<a INT>);
SELECT TRY_CAST(object('a', 'x', 'b', '2') AS OBJECT<b INT, a INT>);
SELECT TRY_CAST(named_struct('a', 'x', 'b', '2') AS OBJECT<b INT, a INT>);
SELECT TRY_CAST(object('a', 'x', 'b', '2') AS STRUCT<b: INT, a: INT>) AS s;
SELECT TRY_CAST(object('o', object('x', 'bad', 'y', '2'), 'l', array(object('z', 'bad')))
  AS OBJECT<l ARRAY<OBJECT<z INT>>, o STRUCT<p: INT, q: INT>>);
SELECT TRY_CAST(CAST(NULL AS OBJECT<a STRING>) AS OBJECT<a INT>);
-- ASSERT: a NOT NULL attribute never is NULL, as in a STRUCT.
SELECT TRY_CAST(object('a', 1000) AS OBJECT<a TINYINT NOT NULL>),
  TRY_CAST(named_struct('a', 1000) AS STRUCT<a: TINYINT NOT NULL>) AS s;
-- ASSERT ERROR: a conversion that can return NULL into a NOT NULL attribute.
SELECT TRY_CAST(object('a', '1') AS OBJECT<a INT NOT NULL>);
SELECT TRY_CAST(named_struct('a', '1') AS STRUCT<a: INT NOT NULL>);
-- ASSERT ERROR: other or repeated names, another number of fields, or no cast of an attribute.
SELECT TRY_CAST(object('a', 1, 'b', 2) AS OBJECT<b INT, c INT>);
SELECT TRY_CAST(named_struct('a', 1, 'a', 2) AS OBJECT<a INT, b INT>);
SELECT TRY_CAST(object('a', 1, 'b', 2) AS STRUCT<a: INT>);
SELECT TRY_CAST(object('a', true) AS OBJECT<a DATE>);
-- ADD FIELDS: the attributes that the source does not have are NULL, also in nested OBJECTs.
SELECT CAST(object('a', '1', 'b', 2) AS OBJECT<x STRING, b INT, y INT, A INT> ADD FIELDS);
SELECT CAST(named_struct('a', '1', 'b', 2) AS OBJECT<x STRING, b INT, y INT, A INT> ADD FIELDS);
SELECT CAST(object('o', named_struct('x', '3'), 'l', array(object('z', 4)))
  AS OBJECT<l ARRAY<OBJECT<w INT, z INT>>, n INT, o OBJECT<y INT, x INT>> ADD FIELDS);
SELECT CAST(object('a', 1, 'b', 2) AS OBJECT<b INT, a INT> ADD FIELDS);
SELECT CAST(object() AS OBJECT<a INT> ADD FIELDS);
SELECT CAST(CAST(NULL AS OBJECT<a STRING>) AS OBJECT<b INT, a INT> ADD FIELDS);
SELECT TRY_CAST(object('a', 'x', 'b', '2') AS OBJECT<c INT, b INT, a INT> ADD FIELDS);
-- ASSERT ERROR: a source attribute is missing in the target, repeated, or has no cast.
SELECT CAST(object('a', 1, 'b', 2) AS OBJECT<a INT, c INT, d INT> ADD FIELDS);
SELECT CAST(named_struct('a', 1, 'a', 2) AS OBJECT<a INT, b INT, c INT> ADD FIELDS);
SELECT CAST(object('a', true) AS OBJECT<a DATE, b INT> ADD FIELDS);
SELECT TRY_CAST(object('a', 1, 'b', 2) AS OBJECT<a INT> ADD FIELDS);
-- ASSERT ERROR: a new attribute is NOT NULL.
SELECT CAST(object('a', 1) AS OBJECT<a INT, b INT NOT NULL> ADD FIELDS);
SELECT TRY_CAST(object('l', array(object('a', 1)))
  AS OBJECT<l ARRAY<OBJECT<a INT, b INT NOT NULL>>> ADD FIELDS);
-- ASSERT ERROR: ADD FIELDS needs an OBJECT as the target, and an OBJECT or STRUCT as the source.
SELECT CAST(object('a', 1) AS STRUCT<a: INT, b: INT> ADD FIELDS);
SELECT CAST(array(object('a', 1)) AS ARRAY<OBJECT<a INT, b INT>> ADD FIELDS);
SELECT CAST(parse_json('{"a":1}') AS OBJECT<a INT, b INT> ADD FIELDS);
-- ASSERT ERROR: the attributes need a type, and `::` has no modifier.
SELECT CAST(object('a', 1) AS OBJECT<a, b> ADD FIELDS);
SELECT object('a', 1) :: OBJECT<a INT, b INT> ADD FIELDS;
-- RENAME FIELDS: the attributes are matched by position, also in nested OBJECTs.
SELECT CAST(object('a', '1', 'b', 2) AS OBJECT<x INT, y STRING> RENAME FIELDS);
SELECT CAST(object('a', '1', 'b', 2) AS OBJECT<b INT, a STRING> RENAME FIELDS);
SELECT CAST(struct('1', 2) AS OBJECT<b INT, a STRING> RENAME FIELDS);
SELECT CAST(named_struct('a', '1', 'a', 2) AS OBJECT<b INT, a STRING> RENAME FIELDS);
SELECT CAST(object('o', named_struct('x', '3', 'y', 4), 'l', array(object('z', 5)))
  AS OBJECT<l OBJECT<y INT, z INT>, o ARRAY<OBJECT<w INT>>> RENAME FIELDS);
SELECT CAST(object() AS OBJECT<> RENAME FIELDS);
SELECT CAST(CAST(NULL AS OBJECT<a STRING>) AS OBJECT<b INT> RENAME FIELDS);
SELECT TRY_CAST(object('a', 'x', 'b', '2') AS OBJECT<b INT, a INT> RENAME FIELDS);
-- ASSERT ERROR: another number of attributes, also in a nested OBJECT.
SELECT CAST(object('a', 1, 'b', 2) AS OBJECT<x INT> RENAME FIELDS);
SELECT CAST(named_struct('a', 1) AS OBJECT<a INT, b INT> RENAME FIELDS);
SELECT TRY_CAST(object('l', array(object('a', 1))) AS OBJECT<l ARRAY<OBJECT<a INT, b INT>>>
  RENAME FIELDS);
-- ASSERT ERROR: a nested OBJECT has the same names in another order.
SELECT CAST(object('k', 1, 'l', array(object('lat', 1.5D, 'lon', 2.5D)))
  AS OBJECT<key BIGINT, l ARRAY<OBJECT<lon DOUBLE, lat DOUBLE>>> RENAME FIELDS);
-- ASSERT ERROR: no cast of an attribute, or a NULL into a NOT NULL attribute.
SELECT CAST(object('a', true) AS OBJECT<b DATE> RENAME FIELDS);
SELECT CAST(object('a', CAST(NULL AS INT)) AS OBJECT<b INT NOT NULL> RENAME FIELDS);
-- ASSERT ERROR: RENAME FIELDS needs an OBJECT as the target, and an OBJECT or STRUCT as the source.
SELECT CAST(object('a', 1) AS STRUCT<b: INT> RENAME FIELDS);
SELECT CAST(array(object('a', 1)) AS ARRAY<OBJECT<b INT>> RENAME FIELDS);
SELECT CAST(parse_json('{"a":1}') AS OBJECT<b INT> RENAME FIELDS);
-- ASSERT ERROR: a CAST has at most one modifier, and `::` has none.
SELECT CAST(object('a', 1) AS OBJECT<b INT, c INT> ADD FIELDS RENAME FIELDS);
SELECT CAST(object('a', 1) AS OBJECT<b INT, c INT> RENAME FIELDS ADD FIELDS);
SELECT object('a', 1) :: OBJECT<b INT> RENAME FIELDS;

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

-- GROUP BY and DISTINCT compare OBJECT values by their attributes (SPARK-62162).
SET spark.sql.objectType.enabled=true;
SET spark.sql.caseSensitive=false;
CREATE TEMPORARY VIEW object_groups AS
  SELECT v, object('a', v, 's', s) AS o
  FROM VALUES (1, 'x'), (1, 'x'), (2, NULL), (2, NULL), (2, 'x') AS t(v, s);
SELECT o, count(*) FROM object_groups GROUP BY o;
SELECT o.a, count(*) FROM object_groups GROUP BY o HAVING o.s = 'x';
SELECT o.a, count(*) FROM object_groups GROUP BY o.a;
SELECT DISTINCT o FROM object_groups;
SELECT count(DISTINCT o), count(DISTINCT v) FROM object_groups;
SELECT o FROM object_groups UNION SELECT o FROM object_groups;
SELECT array(o), count(*) FROM object_groups GROUP BY array(o);
SELECT hash(o) = hash(named_struct('a', o.a, 's', o.s)) FROM object_groups WHERE v = 1;
-- ASSERT: a NULL OBJECT and an OBJECT with NULL attributes are different groups.
SELECT o, count(*)
  FROM VALUES (object('a', CAST(NULL AS INT))), (NULL), (NULL) AS t(o) GROUP BY o;
-- ASSERT: equal attribute values are in one group.
SELECT o, count(*) FROM (SELECT object('d', d) AS o FROM VALUES (0.0D), (-0.0D) AS t(d)) GROUP BY o;
SELECT o, count(*) FROM (SELECT object('m', m) AS o
  FROM VALUES (map('a', 1, 'b', 2)), (map('b', 2, 'a', 1)) AS t(m)) GROUP BY o;
SELECT lower(o.s), count(*) FROM (SELECT object('s', s COLLATE UTF8_LCASE) AS o
  FROM VALUES ('a'), ('A') AS t(s)) GROUP BY o;
-- ASSERT ERROR: an OBJECT is not determined by one of its attributes.
SELECT o FROM object_groups GROUP BY o.a;
-- ASSERT ERROR: a VARIANT attribute cannot be grouped.
SELECT count(*) FROM (SELECT object('v', parse_json('1')) AS o) GROUP BY o;

-- Set operations widen each attribute. It is nullable if it is nullable on either side.
SELECT o, typeof(o) FROM (
  SELECT object('a', 1, 'b', 2L) AS o UNION ALL SELECT object('a', 3L, 'b', NULL)) ORDER BY o;
SELECT object('a', 1) AS o UNION SELECT object('a', 1L) UNION SELECT object('a', NULL);
SELECT object('a', v) AS o FROM object_groups INTERSECT SELECT object('a', 1);
SELECT object('a', 1) AS o INTERSECT ALL SELECT object('a', v) FROM object_groups;
SELECT object('a', 1) AS o EXCEPT SELECT object('a', nullif(2L, 0L));
SELECT object('a', v) AS o FROM object_groups EXCEPT ALL SELECT object('a', 1L);
SELECT array(object('a', 1)) AS l, map('k', object('a', 1)) AS m, named_struct('o', object('a', 1)) AS s
UNION ALL
SELECT array(object('a', 2L)), map('k', object('a', NULL)), named_struct('o', object('a', 2L));
SELECT typeof(o) FROM (SELECT object('A', 1) AS o UNION ALL SELECT object('a', 2L));
WITH RECURSIVE r(o, n) AS (
  SELECT object('a', 1), 1 UNION ALL
  SELECT object('a', IF(o.a IS NULL, 7, NULL)), n + 1 FROM r WHERE n < 4) SELECT o FROM r;
-- ASSERT ERROR: the names, order and number of the attributes must match.
SELECT object('a', 1) UNION ALL SELECT object('b', 1);
SELECT object('a', 1, 'b', 2) INTERSECT SELECT object('b', 2, 'a', 1);
SELECT object('a', 1) EXCEPT SELECT object('a', 1, 'b', 2);
-- ASSERT ERROR: an OBJECT is not converted to a STRUCT.
SELECT object('a', 1) UNION ALL SELECT named_struct('a', 1);
SET spark.sql.caseSensitive=true;
-- ASSERT ERROR: the names differ in case.
SELECT object('A', 1) UNION ALL SELECT object('a', 1);
SET spark.sql.caseSensitive=false;

-- Expressions with several values combine them attribute by attribute (SPARK-62177). lag and
-- lead cast their default to the type of the input apart from nullability, and nullif keeps the
-- type of its first argument.
SELECT o, typeof(o) FROM (
  SELECT IF(v = 1, object('a', v, 'b', 2L), object('a', 3L, 'b', NULL)) AS o FROM object_groups);
SELECT CASE v WHEN 1 THEN object('a', v) WHEN 2 THEN NULL ELSE object('a', 1.5) END FROM object_groups;
SELECT coalesce(object('a', 1), object('a', 2L)), nvl(NULL, object('a', NULL)),
  nullif(object('a', 1), object('a', 1L)), nvl2(NULL, object('a', 1), object('a', 2.5));
SELECT o, typeof(o) FROM VALUES (object('a', 1)), (object('a', 2L)), (object('a', NULL)), (NULL) AS t(o);
SELECT array(object('a', 1), object('a', NULL), object('a', 2L)), map(1, object('a', 1), 2, object('a', 2L));
SELECT map(object('a', 1), 'x', object('a', 2L), 'y');
SELECT greatest(object('a', 1), object('a', 2L)), least(object('a', 1), object('a', 2L));
SELECT object('a', v) IN (object('a', 1L), object('a', NULL)) FROM object_groups;
SELECT object('a', v) IN (SELECT object('a', 1L)) FROM object_groups;
SELECT lag(object('a', v), 1, object('a', 0L)) OVER (ORDER BY v) FROM object_groups;
SELECT array_contains(array(object('a', 1)), object('a', 1L)),
  array_position(array(object('a', 1)), object('a', 1L)),
  array_append(array(object('a', 1)), object('a', NULL)),
  array_insert(array(object('a', 1)), 1, object('a', 2L));
SELECT concat(array(object('a', 1)), array(object('a', 2L))),
  array_union(array(object('a', 1)), array(object('a', 1L), object('a', NULL))),
  map_concat(map('k', object('a', 1)), map('l', object('a', 2L)));
SELECT typeof(coalesce(array(object('a', 1)), array(object('a', 2L)))),
  typeof(coalesce(named_struct('o', object('a', 1)), named_struct('o', object('a', 2L)))),
  typeof(coalesce(object('o', object('a', 1)), object('o', object('a', 2L)))),
  typeof(coalesce(object('A', 1), object('a', 2L)));
-- count(DISTINCT) over an IF of two OBJECT values.
SELECT count(DISTINCT IF(id > 1, object('a', id), object('a', 1L))) FROM range(4);
-- The attribute is NOT NULL in only one of the values, or becomes it when the query is optimized.
SELECT coalesce(object('a', v), object('a', length(o.s))) FROM object_groups WHERE v > 1;
SELECT object('a', nullif(id, NULL)) FROM range(2);
-- ASSERT ERROR: the names, order and number of the attributes must match.
SELECT coalesce(object('a', 1), object('b', 1));
SELECT IF(true, object('a', 1, 'b', 2), object('b', 2, 'a', 1));
SELECT CASE WHEN true THEN object('a', 1) ELSE object('a', 1, 'b', 2) END;
SELECT * FROM VALUES (object('a', 1)), (object('b', 1)) AS t(o);
SELECT object('a', 1) IN (object('b', 1));
SELECT array_append(array(object('a', 1)), object('b', 1));
-- ASSERT ERROR: an OBJECT is not converted to a STRUCT.
SELECT array(object('a', 1), named_struct('a', 1));
SET spark.sql.caseSensitive=true;
-- ASSERT ERROR: the names differ in case.
SELECT coalesce(object('A', 1), object('a', 1));
SET spark.sql.caseSensitive=false;

-- PARTITION BY has the same groups as GROUP BY.
SELECT o, v, count(*) OVER (PARTITION BY o), rank() OVER (PARTITION BY o ORDER BY v)
  FROM object_groups;
SELECT o, v FROM object_groups
  QUALIFY row_number() OVER (PARTITION BY o ORDER BY v) = 1;
-- ASSERT ERROR: an attribute that has no ordering cannot be in a partition key.
SELECT count(*) OVER (PARTITION BY o) FROM (SELECT object('m', map('k', 1)) AS o);
DROP VIEW object_groups;

-- NULLIF and USING with OBJECT equality.
SELECT NULLIF(object('a', 1), object('a', 1)), NULLIF(object('a', 1), object('a', 2));
SELECT o FROM (SELECT object('a', 1) AS o) l JOIN (SELECT object('a', 1L) AS o) r USING (o);

-- OBJECT nested inside ARRAY or STRUCT is comparable (SPARK-62161).
SELECT array(object('a', 1)) = array(object('a', 1));
SELECT named_struct('o', object('a', 1)) < named_struct('o', object('a', 2));
SELECT array(object('a', 1)) = array(object('A', 1L));
-- ASSERT ERROR: attribute names have to match there too.
SELECT array(object('a', 1)) = array(object('b', 1));

-- ASSERT: to_variant_object converts an OBJECT like a STRUCT, at any depth.
SELECT to_json(to_variant_object(object(
  'a', 1,
  'nested', object('x', 2),
  'array', array(object('x', 3)),
  'map', map('k', object('x', 4)),
  'struct', named_struct('o', object('x', 5)),
  'null', CAST(NULL AS STRING))));
SELECT to_json(to_variant_object(object()));
SELECT to_variant_object(CAST(NULL AS OBJECT<a INT>)) IS NULL;
SELECT to_json(variant_from_arrays(array('o'), array(object('a', 1))));
SELECT to_json(variant_from_entries(array(named_struct('k', 'o', 'v', object('a', 1)))));

-- ASSERT: a VARIANT object converts to an OBJECT by attribute name.
SELECT CAST(
  parse_json('{"a":1,"b":"x","nested":{"y":2},"extra":true}')
  AS OBJECT<b STRING, a INT, nested OBJECT<y INT>, missing INT>);
SELECT typeof(CAST(parse_json('{"a":1}') AS OBJECT<a INT>));
SELECT CAST(parse_json('{"A":1}') AS OBJECT<a INT>);
SELECT CAST(parse_json('null') AS OBJECT<a INT>);
SELECT CAST(parse_json('[{"a":1}]') AS ARRAY<OBJECT<a INT>>);
SELECT variant_get(parse_json('{"a":1,"extra":true}'), '$', 'OBJECT<a INT, missing INT>');
SELECT try_variant_get(parse_json('{"a":"bad"}'), '$', 'OBJECT<a INT>');
SELECT TRY_CAST(parse_json('{"a":"bad","b":"x"}') AS OBJECT<a INT, b STRING>);
SELECT TRY_CAST(parse_json('[]') AS OBJECT<a INT>);

-- ASSERT ERROR: a value that does not convert to the attribute type is rejected.
SELECT CAST(parse_json('{"a":"bad"}') AS OBJECT<a INT>);
-- ASSERT ERROR: a missing attribute cannot fill a NOT NULL attribute.
SELECT CAST(parse_json('{}') AS OBJECT<a INT NOT NULL>);

-- ASSERT: like in a STRUCT, CHAR and VARCHAR attributes of a cast target are STRING attributes.
SELECT CAST(parse_json('{"c":"ab"}') AS OBJECT<c CHAR(4)>);
SELECT CAST(object('c', concat('abc', id)) AS OBJECT<c CHAR(2)>),
  CAST(named_struct('c', concat('abc', id)) AS STRUCT<c: CHAR(2)>) FROM range(1);
SELECT length(CAST(object('c', concat('abc', id)) AS OBJECT<c VARCHAR(9)>).c),
  length((array(object('c', concat('abc', id))) :: ARRAY<OBJECT<c CHAR(9)>>)[0].c) FROM range(1);

-- ASSERT ERROR: like a STRUCT, an OBJECT does not cast to VARIANT.
SELECT CAST(object('a', 1) AS VARIANT);
SELECT CAST(array(object('a', 1)) AS VARIANT);

-- ASSERT ERROR: OBJECT and MAP do not cast to each other, at any depth.
SELECT CAST(object('a', 1) AS MAP<STRING, INT>);
SELECT CAST(map('a', 1) AS OBJECT<a INT>);
SELECT CAST(array(object('a', 1)) AS ARRAY<MAP<STRING, INT>>);
SELECT CAST(array(map('a', 1)) AS ARRAY<OBJECT<a INT>>);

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

-- Star expansion returns the attributes in declaration order, as for a STRUCT (SPARK-63480).
CREATE TEMPORARY VIEW object_star AS
SELECT id, CASE WHEN id < 3 THEN object('b', id, 'a', 'x', 'n', object('y', id * 10, 'x', 'z')) END
  AS o FROM VALUES (1), (2), (3) AS t(id);
SELECT o.* FROM object_star ORDER BY b;
SELECT id, object_star.o.n.*, o.* FROM object_star ORDER BY id;
SELECT s.o.* FROM (SELECT named_struct('o', object('a', 1, 'b', named_struct('c', 2))) AS s);
SELECT 1 AS id, o.* FROM (SELECT object() AS o);
SELECT struct(o.*) AS s, coalesce(o.*) AS c FROM (SELECT object('a', 1, 'b', 2) AS o);
-- ASSERT: the column names are those of the same query over a STRUCT.
SELECT count(o.*), count(DISTINCT o.*) FROM object_star;
SELECT count(o.*) FROM (SELECT named_struct('b', 1, 'a', 'x') AS o);
SELECT o.b, count(*) FROM (SELECT o.* FROM object_star) AS o GROUP BY o.b ORDER BY o.b;
SELECT o.* FROM (SELECT object('a', id % 2, 'b', 0) AS o FROM object_star)
  GROUP BY o.a, o.b ORDER BY a;

-- EXCEPT removes columns of the expansion, or attributes of an OBJECT, which stays an OBJECT.
SELECT o.* EXCEPT (a, n) FROM object_star ORDER BY b;
SELECT o.* EXCEPT (a, n.x) FROM object_star ORDER BY b;
SELECT * EXCEPT (o) FROM object_star ORDER BY id;
SELECT * EXCEPT (o.a) FROM object_star ORDER BY id;
SELECT * EXCEPT (o.A, o.n.Y) FROM object_star ORDER BY id;
SELECT typeof(o) FROM (SELECT * EXCEPT (o.b, o.n.y) FROM object_star) LIMIT 1;
-- ASSERT: an OBJECT without attributes is left, and a NULL stays NULL.
SELECT *, o IS NULL AS is_null, typeof(o) AS type
  FROM (SELECT * EXCEPT (o.a, o.b, o.n) FROM object_star) ORDER BY id;
SELECT * EXCEPT (s.o.a) FROM (SELECT named_struct('o', object('a', 1, 'b', 2), 'c', 3) AS s);
SELECT * EXCEPT (o.s.a) FROM (SELECT object('s', named_struct('a', 1, 'b', 2), 'c', 3) AS o);
-- ASSERT: the other attributes stay NOT NULL, so these casts are allowed.
SELECT CAST(o AS OBJECT<b INT NOT NULL, n OBJECT<y INT NOT NULL> NOT NULL>)
  FROM (SELECT * EXCEPT (o.a, o.n.x) FROM object_star) ORDER BY id;
SELECT CAST(o AS OBJECT<s STRUCT<n: OBJECT<y INT NOT NULL> NOT NULL> NOT NULL>)
  FROM (SELECT * EXCEPT (o.s.n.x)
    FROM (SELECT object('s', named_struct('n', object('x', 1, 'y', 2))) AS o));
-- ASSERT: a NULL STRUCT or OBJECT around the rebuilt OBJECT stays NULL.
SELECT * EXCEPT (o.s.n.x), o.s.n IS NULL AS is_null
  FROM (SELECT object('s', IF(id = 1, named_struct('n', object('x', 1, 'y', 2)), NULL)) AS o
    FROM VALUES (1), (2) AS t(id)) ORDER BY is_null;
SELECT * EXCEPT (s.o.a), s.o IS NULL AS is_null
  FROM (SELECT IF(id = 1, named_struct('o', object('a', 1, 'b', 2)), NULL) AS s
    FROM VALUES (1), (2) AS t(id)) ORDER BY is_null;
SELECT * EXCEPT (rid, o.a, o.n.x) FROM VALUES (1), (2) AS l(id)
  LEFT JOIN (SELECT 1 AS rid, object('a', 1, 'b', 2, 'n', object('x', 3, 'y', 4)) AS o)
  ON id = rid ORDER BY id;
SELECT id, o, o.n, o.n.y FROM VALUES (1), (2) AS l(id)
  LEFT JOIN (SELECT * EXCEPT (o.a, o.n.x)
    FROM (SELECT 1 AS rid, object('a', 1, 'b', 2, 'n', object('x', 3, 'y', 4)) AS o))
  ON id = rid ORDER BY id;
-- ASSERT: the generated column name shows the rebuilt value, as for a STRUCT.
SELECT struct(* EXCEPT (o.a, o.n.x)) FROM object_star ORDER BY id;
SELECT count(* EXCEPT (o.a, o.n.x)) FROM object_star;
SELECT struct(* EXCEPT (o.n.x)) FROM (SELECT object('n', object('x', 1, 'y', 2)) AS o);
SELECT struct(* EXCEPT (o.n.x))
  FROM (SELECT named_struct('n', named_struct('x', 1, 'y', 2)) AS o);
-- ASSERT: the total of a ROLLUP is a NULL OBJECT.
SELECT * EXCEPT (o.a) FROM (SELECT object('a', 1, 'b', 2) AS o) GROUP BY ROLLUP (o)
  ORDER BY o NULLS LAST;
SELECT * EXCEPT (o.n.x) FROM (SELECT object('a', 1, 'n', object('x', 1, 'y', 2)) AS o)
  GROUP BY ROLLUP (o) ORDER BY o NULLS LAST;

-- ASSERT ERROR: the attribute does not exist, or is removed twice, or the value is not an OBJECT.
SELECT o.* EXCEPT (missing) FROM object_star;
SELECT * EXCEPT (o.missing) FROM object_star;
SELECT * EXCEPT (o, o.a) FROM object_star;
SELECT o.a.* FROM object_star;
SELECT * EXCEPT (o.a) FROM (SELECT array(object('a', 1)) AS o);
-- ASSERT ERROR: the error for an OBJECT rebuilt by * EXCEPT shows the rebuilt value.
SELECT upper(* EXCEPT (o.n.x)) FROM (SELECT object('n', object('x', 1, 'y', 2)) AS o);
-- ASSERT ERROR: the rebuilt OBJECT needs the whole `o`, not only the attributes that are left.
SELECT * EXCEPT (o.a) FROM (SELECT object('a', 1, 'b', 2) AS o) GROUP BY o.b;

DROP VIEW object_star;

-- Field access on an ARRAY of OBJECT returns the field of every element (SPARK-63537).
CREATE TEMPORARY VIEW object_array AS
SELECT id, CASE id
    WHEN 1 THEN array(object('a', 1, 'B', 'x', 'n', array(object('c', 10), object('c', 11)),
      's', named_struct('d', 1.5)), NULL)
    WHEN 2 THEN array() END AS arr
  FROM VALUES (1), (2), (3) AS t(id);
SELECT id, arr.a, arr.b, object_array.arr.`B`, arr['a'], arr.s.d FROM object_array ORDER BY id;
SELECT array(object('a', 1)).a, typeof(array(object('a', 1)).a);
-- ASSERT: a NULL element gives a NULL, also if the attribute is NOT NULL.
SELECT CAST(array(object('a', 1), NULL) AS ARRAY<OBJECT<a INT NOT NULL>>).a;
-- ASSERT: the field of an ARRAY in an ARRAY is an ARRAY of ARRAYs, and can be indexed.
SELECT arr.n, arr[0].n.c, arr.n[0].c FROM object_array WHERE id = 1;
SELECT transform(arr, e -> e.n.c) FROM object_array WHERE id = 1;
SELECT array_contains(arr.a, 1), explode(arr.a) FROM object_array WHERE id = 1;
SELECT arr.a, count(*) FROM object_array GROUP BY arr.a ORDER BY arr.a;
SELECT s.arr.a FROM (SELECT named_struct('arr', arr) AS s FROM object_array WHERE id = 1);
-- ASSERT: the elements keep the collation of the attribute.
SELECT typeof(array(object('s', 'A' COLLATE UTF8_LCASE)).s),
  array(object('s', 'A' COLLATE UTF8_LCASE)).s = array('a' COLLATE UTF8_LCASE);
-- ASSERT ERROR: as for an ARRAY of STRUCT, only the elements of one ARRAY are read, the field
-- must exist, and it cannot be expanded.
SELECT arr.n.c FROM object_array;
SELECT array(array(named_struct('c', 1))).c;
SELECT arr.missing FROM object_array;
SELECT array(named_struct('a', 1)).missing;
SELECT arr.* FROM object_array;
DROP VIEW object_array;

-- ASSERT ERROR: missing fields and non-string extraction keys are rejected.
SELECT object('a', 1).missing;
SELECT object('a', 1)[0];

-- Field names are case-sensitive under the case-sensitive resolver.
SET spark.sql.caseSensitive=true;
SELECT object('A', 1, 'a', 2).A, object('A', 1, 'a', 2).a;
SELECT array(object('A', 1, 'a', 2)).A, array(object('A', 1, 'a', 2)).a;
-- ASSERT ERROR: differently cased field is not found.
SELECT object('a', 1).A;
SELECT array(object('a', 1)).A;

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

-- ASSERT: whole OBJECT values with different collations follow the precedence rules of STRING.
SELECT coalesce(object('s', CAST('A' AS STRING COLLATE UTF8_LCASE)), object('s', 'x'));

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

-- ASSERT: to_xml writes an OBJECT like a STRUCT, at any depth (SPARK-63481).
SELECT to_xml(object('a', 1, 'b', 'x'));
SELECT to_xml(object('_id', 7, '_VALUE', 'x'), map('rowTag', 'r'));
SELECT to_xml(object(
  'o', object('_id', 1, 'x', 2),
  'a', array(object('x', 3), object('x', 4)),
  'm', map('k', object('x', 5)),
  's', named_struct('o', object('x', 6))), map('rowTag', 'r'));
SELECT to_xml(object('e', object(), 'n', CAST(NULL AS OBJECT<x INT>)));
SELECT to_xml(object());
SELECT to_xml(CAST(NULL AS OBJECT<a INT>));
SELECT to_xml(object('v', parse_json('{"a":1}')), map('singleVariantColumn', 'v'));

-- ASSERT: from_xml reads an OBJECT by attribute name, at any depth.
SELECT from_xml('<p><b>x</b><a>1</a><c>true</c></p>', 'OBJECT<a INT, b STRING>');
SELECT from_xml('<p id="7">x</p>', 'OBJECT<_id INT, _VALUE STRING>');
SELECT from_xml('<p><o id="1"><x>2</x></o><s><o><x>3</x></o></s></p>',
  'OBJECT<o OBJECT<x INT, _id INT>, s STRUCT<o OBJECT<x INT>>>');
SELECT from_xml('<p><o><a>1</a></o></p>', 'o OBJECT<a INT>');
SELECT from_xml('<p><o><a>1</a></o><o><a>2</a></o></p>', 'o ARRAY<OBJECT<a INT>>');
SELECT from_xml('<p><m><k><a>1</a></k></m></p>', 'm MAP<STRING, OBJECT<a INT>>');
SELECT from_xml('<p><o/><n>x</n></p>', 'OBJECT<o OBJECT<a INT>, n OBJECT<_VALUE STRING>>');
SELECT from_xml('<p><d>31/12/2026</d></p>', 'OBJECT<d DATE>', map('dateFormat', 'dd/MM/yyyy'));
SELECT from_xml('<p><o><a>1</a><b>2</b></o><c>3</c></p>',
  'OBJECT<o OBJECT<a INT, xs_any STRING>, xs_any STRING>');
SELECT from_xml('<p><O><A>1</A></O></p>', 'OBJECT<o OBJECT<a INT>>');
SELECT from_xml(CAST(NULL AS STRING), 'OBJECT<a INT>');
SELECT typeof(from_xml(to_xml(object('a', 1)), 'OBJECT<a INT>'));
-- ASSERT: the inferred schema stays a STRUCT.
SELECT schema_of_xml('<p><o><a>1</a></o></p>');

-- ASSERT: malformed input follows the parse mode, and the corrupt record column is filled.
SELECT from_xml('<p><a>1</p>', 'OBJECT<a INT>');
SELECT from_xml('<p><a>x</a></p>', 'OBJECT<a INT, _corrupt_record STRING>');
SELECT from_xml('<p><a>1</a></p>', 'OBJECT<_corrupt_record STRING, a INT>');
-- ASSERT ERROR: FAILFAST rejects malformed input.
SELECT from_xml('<p><a>1</p>', 'OBJECT<a INT>', map('mode', 'FAILFAST'));
-- ASSERT ERROR: the corrupt record column must be a nullable STRING.
SELECT from_xml('<p/>', 'OBJECT<a INT, _corrupt_record INT>');
-- ASSERT ERROR: the names differ only in case, or the schema is not a row.
SELECT from_xml('<p/>', 'OBJECT<a INT, A INT>');
SELECT from_xml('<p/>', 'ARRAY<OBJECT<a INT>>');
-- ASSERT ERROR: the type is disabled.
SET spark.sql.objectType.enabled=false;
SELECT from_xml('<p><a>1</a></p>', 'OBJECT<a INT>');
SET spark.sql.objectType.enabled=true;

-- ASSERT ERROR: a STRING does not cast to an OBJECT.
SELECT CAST('{"a":1}' AS OBJECT<a INT>);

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

-- ASSERT ERROR: reordered, renamed, degree-mismatched, incompatible, and STRUCT/OBJECT return
-- assignments are rejected.
CREATE TEMPORARY FUNCTION object_return_reordered()
  RETURNS OBJECT<a INT, b STRING> RETURN object('b', 1, 'a', 'x');
CREATE TEMPORARY FUNCTION object_return_renamed()
  RETURNS OBJECT<a INT, b STRING> RETURN object('renamed', 1, 'b', 'x');
CREATE TEMPORARY FUNCTION object_return_degree()
  RETURNS OBJECT<a INT, b STRING> RETURN object('a', 1);
CREATE TEMPORARY FUNCTION object_return_incompatible()
  RETURNS OBJECT<a INT> RETURN object('a', array(1));
CREATE TEMPORARY FUNCTION object_return_struct()
  RETURNS OBJECT<a INT> RETURN named_struct('a', 1);
CREATE TEMPORARY FUNCTION struct_return_object()
  RETURNS STRUCT<a: INT> RETURN object('a', 1);

-- A body that can return a NULL in a NOT NULL attribute is accepted.
CREATE TEMPORARY FUNCTION object_return_nullable()
  RETURNS OBJECT<a INT NOT NULL> RETURN object('a', CAST(NULL AS INT));
-- ASSERT ERROR: a call fails for an actual NULL in a NOT NULL attribute.
SELECT object_return_nullable();
DROP TEMPORARY FUNCTION object_return_nullable;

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
