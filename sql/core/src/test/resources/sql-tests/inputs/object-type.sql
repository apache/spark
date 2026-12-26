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

-- ASSERT: to_variant_object converts an OBJECT like a STRUCT, at any depth.
SELECT to_json(to_variant_object(object(
  'a', 1,
  'nested', object('x', 2),
  'array', array(object('x', 3)),
  'map', map('k', object('x', 4)),
  'struct', named_struct('o', object('x', 5)),
  'null', CAST(NULL AS STRING))));
SELECT to_json(to_variant_object(object()));
SELECT to_variant_object(CAST(NULL AS OBJECT<a INT>));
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

-- ASSERT ERROR: CHAR and VARCHAR attributes are not supported as cast targets yet.
SELECT CAST(parse_json('{"c":"ab"}') AS OBJECT<c CHAR(4)>);

-- ASSERT ERROR: like a STRUCT, an OBJECT does not cast to VARIANT.
SELECT CAST(object('a', 1) AS VARIANT);
SELECT CAST(array(object('a', 1)) AS VARIANT);

-- ASSERT ERROR: OBJECT and MAP do not cast to each other, at any depth.
SELECT CAST(object('a', 1) AS MAP<STRING, INT>);
SELECT CAST(map('a', 1) AS OBJECT<a INT>);
SELECT CAST(array(object('a', 1)) AS ARRAY<MAP<STRING, INT>>);
SELECT CAST(array(map('a', 1)) AS ARRAY<OBJECT<a INT>>);
