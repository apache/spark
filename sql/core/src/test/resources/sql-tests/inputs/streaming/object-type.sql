SET spark.sql.objectType.enabled = true;

DROP TABLE IF EXISTS streaming_sql_golden_object_enabled_source;
DROP TABLE IF EXISTS streaming_sql_golden_object_enabled_sink;

CREATE TABLE streaming_sql_golden_object_enabled_source (v INT) USING parquet;
INSERT INTO streaming_sql_golden_object_enabled_source VALUES (1), (2);

CREATE TABLE streaming_sql_golden_object_enabled_sink (v INT) USING parquet;

CREATE FLOW streaming_sql_golden_object_enabled_flow AS
INSERT INTO streaming_sql_golden_object_enabled_sink BY NAME
SELECT CAST(v AS OBJECT<a INT>) AS v
FROM STREAM(streaming_sql_golden_object_enabled_source);

REFRESH FLOW streaming_sql_golden_object_enabled_flow;

DROP TABLE IF EXISTS streaming_sql_golden_object_append_sink;
CREATE TABLE streaming_sql_golden_object_append_sink (v INT, shape STRING) USING parquet;

CREATE FLOW streaming_sql_golden_object_append_flow AS
INSERT INTO streaming_sql_golden_object_append_sink BY NAME
SELECT v, typeof(object_append(object('v', v), 'b', 1)) AS shape
FROM STREAM(streaming_sql_golden_object_enabled_source)
WHERE object_append(object('v', v), 'b', 1) = object('v', 2, 'b', 1);

REFRESH FLOW streaming_sql_golden_object_append_flow;

SELECT v, shape FROM streaming_sql_golden_object_append_sink ORDER BY v;

DROP TABLE streaming_sql_golden_object_append_sink;

DROP TABLE IF EXISTS streaming_sql_golden_object_eq_sink;
CREATE TABLE streaming_sql_golden_object_eq_sink (v INT) USING parquet;

CREATE FLOW streaming_sql_golden_object_eq_flow AS
INSERT INTO streaming_sql_golden_object_eq_sink BY NAME
SELECT v
FROM STREAM(streaming_sql_golden_object_enabled_source)
WHERE object('a', v) = object('a', 1);

REFRESH FLOW streaming_sql_golden_object_eq_flow;
SELECT v FROM streaming_sql_golden_object_eq_sink ORDER BY v;

DROP TABLE IF EXISTS streaming_sql_golden_object_eqns_sink;
CREATE TABLE streaming_sql_golden_object_eqns_sink (v INT) USING parquet;

CREATE FLOW streaming_sql_golden_object_eqns_flow AS
INSERT INTO streaming_sql_golden_object_eqns_sink BY NAME
SELECT v
FROM STREAM(streaming_sql_golden_object_enabled_source)
WHERE object('a', v) <=> object('a', 2);

REFRESH FLOW streaming_sql_golden_object_eqns_flow;
SELECT v FROM streaming_sql_golden_object_eqns_sink ORDER BY v;

-- Field access on an ARRAY of OBJECT (SPARK-63537).
DROP TABLE IF EXISTS streaming_sql_golden_object_array_sink;
CREATE TABLE streaming_sql_golden_object_array_sink (a ARRAY<INT>) USING parquet;

CREATE FLOW streaming_sql_golden_object_array_flow AS
INSERT INTO streaming_sql_golden_object_array_sink BY NAME
SELECT array(object('a', v, 'b', 'x'), NULL).a AS a
FROM STREAM(streaming_sql_golden_object_enabled_source);

REFRESH FLOW streaming_sql_golden_object_array_flow;
SELECT a FROM streaming_sql_golden_object_array_sink ORDER BY a;
DROP TABLE streaming_sql_golden_object_array_sink;

-- Ordering comparison of OBJECT values (SPARK-62161).
DROP TABLE IF EXISTS streaming_sql_golden_object_lt_sink;
CREATE TABLE streaming_sql_golden_object_lt_sink (v INT) USING parquet;

CREATE FLOW streaming_sql_golden_object_lt_flow AS
INSERT INTO streaming_sql_golden_object_lt_sink BY NAME
SELECT v
FROM STREAM(streaming_sql_golden_object_enabled_source)
WHERE object('a', v) < object('a', 2);

REFRESH FLOW streaming_sql_golden_object_lt_flow;
SELECT v FROM streaming_sql_golden_object_lt_sink ORDER BY v;

DROP TABLE streaming_sql_golden_object_lt_sink;

DROP TABLE IF EXISTS streaming_sql_golden_object_pick_sink;
CREATE TABLE streaming_sql_golden_object_pick_sink (v INT, b BOOLEAN) USING parquet;

CREATE FLOW streaming_sql_golden_object_pick_flow AS
INSERT INTO streaming_sql_golden_object_pick_sink BY NAME
SELECT v, object_pick(object('a', v, 'b', v * 10), 'b') = object('b', 10) AS b
FROM STREAM(streaming_sql_golden_object_enabled_source);

REFRESH FLOW streaming_sql_golden_object_pick_flow;
SELECT v, b FROM streaming_sql_golden_object_pick_sink ORDER BY v;

DROP TABLE streaming_sql_golden_object_pick_sink;

DROP TABLE IF EXISTS streaming_sql_golden_object_delete_sink;
CREATE TABLE streaming_sql_golden_object_delete_sink (v INT, b BOOLEAN) USING parquet;

CREATE FLOW streaming_sql_golden_object_delete_flow AS
INSERT INTO streaming_sql_golden_object_delete_sink BY NAME
SELECT v, object_delete(object('a', v, 'b', v * 10), 'a') = object('b', 10) AS b
FROM STREAM(streaming_sql_golden_object_enabled_source);

REFRESH FLOW streaming_sql_golden_object_delete_flow;
SELECT v, b FROM streaming_sql_golden_object_delete_sink ORDER BY v;

DROP TABLE streaming_sql_golden_object_delete_sink;

-- A CAST that only makes an attribute nullable, one that converts it, one that reorders two, one
-- from a STRUCT and back, a TRY_CAST that fails for one attribute, one that adds an attribute, and
-- one that renames two.
DROP TABLE IF EXISTS streaming_sql_golden_object_cast_sink;
CREATE TABLE streaming_sql_golden_object_cast_sink (
  v INT, a INT, b BIGINT, c STRING, d STRING, e STRING, f STRING, g STRING) USING parquet;

CREATE FLOW streaming_sql_golden_object_cast_flow AS
INSERT INTO streaming_sql_golden_object_cast_sink BY NAME
SELECT v, CAST(object('a', coalesce(v, 0)) AS OBJECT<a INT>).a AS a,
  CAST(object('a', v) AS OBJECT<a BIGINT>).a AS b,
  to_json(CAST(object('a', v, 'b', v + 1) AS OBJECT<b BIGINT, a INT>)) AS c,
  to_json(CAST(CAST(named_struct('a', v, 'b', v + 1) AS OBJECT<b BIGINT, a INT>)
    AS STRUCT<x: BIGINT, y: STRING>)) AS d,
  TRY_CAST(object('a', IF(v = 1, 'x', '3'), 'b', v) AS OBJECT<b STRING, a INT>)::STRING AS e,
  CAST(object('a', v) AS OBJECT<b INT, a BIGINT> ADD FIELDS)::STRING AS f,
  to_json(CAST(object('a', v, 'b', v + 1) AS OBJECT<b BIGINT, a INT> RENAME FIELDS)) AS g
FROM STREAM(streaming_sql_golden_object_enabled_source);

REFRESH FLOW streaming_sql_golden_object_cast_flow;
SELECT v, a, b, c, d, e, f, g FROM streaming_sql_golden_object_cast_sink ORDER BY v;

DROP TABLE streaming_sql_golden_object_cast_sink;

-- UNION ALL of OBJECT values that differ in nullability and in the type of an attribute.
DROP TABLE IF EXISTS streaming_sql_golden_object_union_sink;
CREATE TABLE streaming_sql_golden_object_union_sink (a BIGINT, shape STRING) USING parquet;

CREATE FLOW streaming_sql_golden_object_union_flow AS
INSERT INTO streaming_sql_golden_object_union_sink BY NAME
SELECT o.a AS a, typeof(o) AS shape FROM (
  SELECT object('a', coalesce(v, 0)) AS o
  FROM STREAM(streaming_sql_golden_object_enabled_source)
  UNION ALL
  SELECT object('a', nullif(v * 10L, 20L)) AS o
  FROM STREAM(streaming_sql_golden_object_enabled_source));

REFRESH FLOW streaming_sql_golden_object_union_flow;
SELECT a, shape FROM streaming_sql_golden_object_union_sink ORDER BY a;

DROP TABLE streaming_sql_golden_object_union_sink;

-- The common type of OBJECT values that differ in nullability and in the type of an attribute.
DROP TABLE IF EXISTS streaming_sql_golden_object_common_sink;
CREATE TABLE streaming_sql_golden_object_common_sink (a BIGINT, shape STRING) USING parquet;

CREATE FLOW streaming_sql_golden_object_common_flow AS
INSERT INTO streaming_sql_golden_object_common_sink BY NAME
SELECT o.a AS a, typeof(o) AS shape FROM (
  SELECT IF(v > 1, object('a', nullif(v * 10L, 20L)), coalesce(object('a', 1), object('a', v))) AS o
  FROM STREAM(streaming_sql_golden_object_enabled_source));

REFRESH FLOW streaming_sql_golden_object_common_flow;
SELECT a, shape FROM streaming_sql_golden_object_common_sink ORDER BY a;

DROP TABLE streaming_sql_golden_object_common_sink;

DROP TABLE streaming_sql_golden_object_eq_sink;
DROP TABLE streaming_sql_golden_object_eqns_sink;

DROP TABLE IF EXISTS streaming_sql_golden_object_field_sink;
CREATE TABLE streaming_sql_golden_object_field_sink (a INT) USING parquet;

CREATE FLOW streaming_sql_golden_object_field_flow AS
INSERT INTO streaming_sql_golden_object_field_sink BY NAME
SELECT object('a', v).a AS a
FROM STREAM(streaming_sql_golden_object_enabled_source);

REFRESH FLOW streaming_sql_golden_object_field_flow;
SELECT a FROM streaming_sql_golden_object_field_sink ORDER BY a;

DROP TABLE streaming_sql_golden_object_field_sink;

-- Star expansion of an OBJECT (SPARK-63480)
DROP TABLE IF EXISTS streaming_sql_golden_object_star_sink;
CREATE TABLE streaming_sql_golden_object_star_sink (a INT, b INT, shape STRING) USING parquet;

CREATE FLOW streaming_sql_golden_object_star_flow AS
INSERT INTO streaming_sql_golden_object_star_sink BY NAME
SELECT o.*, typeof(o) AS shape
FROM (
  SELECT * EXCEPT (o.c)
  FROM (
    SELECT object('a', v, 'c', 'x', 'b', v + 1) AS o
    FROM STREAM(streaming_sql_golden_object_enabled_source)));

REFRESH FLOW streaming_sql_golden_object_star_flow;
SELECT a, b, shape FROM streaming_sql_golden_object_star_sink ORDER BY a;

DROP TABLE streaming_sql_golden_object_star_sink;

-- from_xml and to_xml of an OBJECT (SPARK-63481)
DROP TABLE IF EXISTS streaming_sql_golden_object_xml_sink;
CREATE TABLE streaming_sql_golden_object_xml_sink (a INT, shape STRING) USING parquet;

CREATE FLOW streaming_sql_golden_object_xml_flow AS
INSERT INTO streaming_sql_golden_object_xml_sink BY NAME
SELECT o.n.a AS a, typeof(o) AS shape
FROM (
  SELECT from_xml(to_xml(object('n', object('a', v))), 'OBJECT<n OBJECT<a INT>>') AS o
  FROM STREAM(streaming_sql_golden_object_enabled_source));

REFRESH FLOW streaming_sql_golden_object_xml_flow;
SELECT a, shape FROM streaming_sql_golden_object_xml_sink ORDER BY a;

DROP TABLE streaming_sql_golden_object_xml_sink;

-- GROUP BY an OBJECT (SPARK-62162). The second refresh reads the groups back from the state store.
DROP TABLE IF EXISTS streaming_sql_golden_object_group_source;
DROP TABLE IF EXISTS streaming_sql_golden_object_group_sink;
CREATE TABLE streaming_sql_golden_object_group_source (
  event_time TIMESTAMP, a INT, d DOUBLE) USING parquet;
INSERT INTO streaming_sql_golden_object_group_source VALUES
  (TIMESTAMP '2024-01-01 00:00:01', 1, 0.0D),
  (TIMESTAMP '2024-01-01 00:00:02', 1, -0.0D),
  (TIMESTAMP '2024-01-01 00:00:03', NULL, 0.0D);
CREATE TABLE streaming_sql_golden_object_group_sink (
  a INT, d DOUBLE, event_count BIGINT) USING parquet;

CREATE FLOW streaming_sql_golden_object_group_flow AS
INSERT INTO streaming_sql_golden_object_group_sink BY NAME
SELECT object('a', a, 'd', d).a AS a, object('a', a, 'd', d).d AS d, count(*) AS event_count
FROM STREAM(streaming_sql_golden_object_group_source)
  WATERMARK event_time DELAY OF INTERVAL 10 SECONDS
GROUP BY window(event_time, '1 minute'), object('a', a, 'd', d);

REFRESH FLOW streaming_sql_golden_object_group_flow;
SELECT * FROM streaming_sql_golden_object_group_sink ORDER BY a;

INSERT INTO streaming_sql_golden_object_group_source VALUES
  (TIMESTAMP '2024-01-01 00:00:04', 1, 0.0D),
  (TIMESTAMP '2024-01-01 00:10:00', 0, 0.0D);
REFRESH FLOW streaming_sql_golden_object_group_flow;
SELECT * FROM streaming_sql_golden_object_group_sink ORDER BY a;

DROP TABLE streaming_sql_golden_object_group_source;
DROP TABLE streaming_sql_golden_object_group_sink;
DROP TABLE streaming_sql_golden_object_enabled_source;
DROP TABLE streaming_sql_golden_object_enabled_sink;

SET spark.sql.objectType.enabled = false;

DROP TABLE IF EXISTS streaming_sql_golden_object_disabled_source;
DROP TABLE IF EXISTS streaming_sql_golden_object_disabled_sink;

CREATE TABLE streaming_sql_golden_object_disabled_source (v INT) USING parquet;
INSERT INTO streaming_sql_golden_object_disabled_source VALUES (1), (2);

CREATE TABLE streaming_sql_golden_object_disabled_sink (v INT) USING parquet;

CREATE FLOW streaming_sql_golden_object_disabled_flow AS
INSERT INTO streaming_sql_golden_object_disabled_sink BY NAME
SELECT CAST(v AS OBJECT<a INT>) AS v
FROM STREAM(streaming_sql_golden_object_disabled_source);

DROP TABLE streaming_sql_golden_object_disabled_source;
DROP TABLE streaming_sql_golden_object_disabled_sink;
