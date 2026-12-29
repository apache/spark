--SET spark.sql.objectType.enabled=true
--SET spark.sql.caseSensitive=false
--SET spark.sql.ansi.enabled=true

DROP TABLE IF EXISTS streaming_sql_object_constructor_source;
DROP TABLE IF EXISTS streaming_sql_object_constructor_sink;

CREATE TABLE streaming_sql_object_constructor_source (id INT) USING parquet;
INSERT INTO streaming_sql_object_constructor_source VALUES (1), (2);
CREATE TABLE streaming_sql_object_constructor_sink (id INT, shape STRING) USING parquet;

CREATE FLOW streaming_sql_object_constructor_flow AS
INSERT INTO streaming_sql_object_constructor_sink BY NAME
SELECT id, typeof(object('id', id)) AS shape
FROM STREAM(streaming_sql_object_constructor_source);

REFRESH FLOW streaming_sql_object_constructor_flow;
SELECT * FROM streaming_sql_object_constructor_sink ORDER BY id;

-- STRING and JSON conversions run on streaming OBJECT values.
DROP TABLE IF EXISTS streaming_sql_object_string_json_sink;
CREATE TABLE streaming_sql_object_string_json_sink
  (id INT, rendered STRING, json STRING, parsed STRING) USING parquet;
CREATE FLOW streaming_sql_object_string_json_flow AS
INSERT INTO streaming_sql_object_string_json_sink BY NAME
SELECT
  id,
  CAST(object('id', id) AS STRING) AS rendered,
  to_json(object('id', id)) AS json,
  CAST(from_json(to_json(object('id', id)), 'OBJECT<id INT>') AS STRING) AS parsed
FROM STREAM(streaming_sql_object_constructor_source);
REFRESH FLOW streaming_sql_object_string_json_flow;
SELECT * FROM streaming_sql_object_string_json_sink ORDER BY id;
DROP TABLE streaming_sql_object_string_json_sink;

-- An OBJECT argument and an OBJECT result are assigned to their declared types.
DROP TABLE IF EXISTS streaming_sql_object_assignment_sink;
CREATE TABLE streaming_sql_object_assignment_sink (id INT, shape STRING, value STRING)
USING parquet;
CREATE TEMPORARY FUNCTION streaming_sql_object_assign(o OBJECT<id BIGINT>)
  RETURNS OBJECT<id DOUBLE> RETURN o;

CREATE FLOW streaming_sql_object_assignment_flow AS
INSERT INTO streaming_sql_object_assignment_sink BY NAME
SELECT
  id,
  typeof(streaming_sql_object_assign(object('id', id))) AS shape,
  CAST(streaming_sql_object_assign(object('id', id)) AS STRING) AS value
FROM STREAM(streaming_sql_object_constructor_source);
REFRESH FLOW streaming_sql_object_assignment_flow;
SELECT * FROM streaming_sql_object_assignment_sink ORDER BY id;

DROP TEMPORARY FUNCTION streaming_sql_object_assign;
DROP TABLE streaming_sql_object_assignment_sink;

-- VARIANT conversions run on streaming OBJECT values.
DROP TABLE IF EXISTS streaming_sql_object_variant_sink;
CREATE TABLE streaming_sql_object_variant_sink
  (id INT, variant_json STRING, parsed_type STRING, round_trip STRING) USING parquet;
CREATE FLOW streaming_sql_object_variant_flow AS
INSERT INTO streaming_sql_object_variant_sink BY NAME
SELECT
  id,
  to_json(to_variant_object(object('id', id))) AS variant_json,
  typeof(CAST(to_variant_object(object('id', id)) AS OBJECT<id INT>)) AS parsed_type,
  to_json(to_variant_object(
    CAST(to_variant_object(object('id', id)) AS OBJECT<id INT>))) AS round_trip
FROM STREAM(streaming_sql_object_constructor_source);
REFRESH FLOW streaming_sql_object_variant_flow;
SELECT * FROM streaming_sql_object_variant_sink ORDER BY id;
DROP TABLE streaming_sql_object_variant_sink;

-- OBJECT values are the keys of a join of two streams.
DROP TABLE IF EXISTS streaming_sql_object_join_sink;
CREATE TABLE streaming_sql_object_join_sink (id INT, other INT) USING parquet;
CREATE FLOW streaming_sql_object_join_flow AS
INSERT INTO streaming_sql_object_join_sink BY NAME
SELECT l.id AS id, r.id AS other
FROM STREAM(streaming_sql_object_constructor_source) AS l
JOIN STREAM(streaming_sql_object_constructor_source) AS r
  ON object('id', l.id) = object('ID', CAST(r.id AS BIGINT))
  -- The optimizer simplifies the first IF only, which makes the attribute of this side NOT NULL.
  AND object('id', IF(1 = 1, coalesce(l.id, 0), NULL)) = object('id', IF(r.id = 9, NULL, r.id));
REFRESH FLOW streaming_sql_object_join_flow;
SELECT * FROM streaming_sql_object_join_sink ORDER BY id;
DROP TABLE streaming_sql_object_join_sink;

DROP TABLE streaming_sql_object_constructor_source;
DROP TABLE streaming_sql_object_constructor_sink;

SELECT typeof(object());
