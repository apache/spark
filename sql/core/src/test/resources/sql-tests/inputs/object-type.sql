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

-- ASSERT ERROR: explicit CAST between distinct OBJECT types stays rejected.
SELECT CAST(object('a', 1) AS OBJECT<a BIGINT>);
SELECT CAST(CAST(NULL AS OBJECT<a INT>) AS OBJECT<a BIGINT>);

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
