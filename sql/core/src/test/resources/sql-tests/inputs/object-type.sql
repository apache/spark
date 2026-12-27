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
