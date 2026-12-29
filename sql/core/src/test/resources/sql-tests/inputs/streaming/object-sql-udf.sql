-- SQL functions that return an OBJECT in a streaming flow.
SET spark.sql.objectType.enabled = true;

DROP TABLE IF EXISTS streaming_sql_golden_object_udf_source;
DROP TABLE IF EXISTS streaming_sql_golden_object_udf_sink;

CREATE TABLE streaming_sql_golden_object_udf_source (v INT COMMENT 'the value') USING parquet;
INSERT INTO streaming_sql_golden_object_udf_source VALUES (1), (2), (NULL);

CREATE FUNCTION streaming_sql_golden_object_udf(x INT) RETURNS OBJECT<a INT, b INT>
RETURN CASE WHEN x > 1 THEN object('a', x, 'b', x) ELSE object('a', x, 'b', -x) END;

CREATE TABLE streaming_sql_golden_object_udf_sink (v INT, b INT, s STRING) USING parquet;

CREATE FLOW streaming_sql_golden_object_udf_flow AS
INSERT INTO streaming_sql_golden_object_udf_sink BY NAME
SELECT
  v,
  streaming_sql_golden_object_udf(v).b AS b,
  to_json(streaming_sql_golden_object_udf(v)) AS s
FROM STREAM(streaming_sql_golden_object_udf_source);

REFRESH FLOW streaming_sql_golden_object_udf_flow;
SELECT v, b, s FROM streaming_sql_golden_object_udf_sink ORDER BY v;

DROP FUNCTION streaming_sql_golden_object_udf;
DROP TABLE streaming_sql_golden_object_udf_source;
DROP TABLE streaming_sql_golden_object_udf_sink;
