SET spark.sql.vectorType.enabled = true;

DROP TABLE IF EXISTS streaming_sql_golden_vector_enabled_source;
DROP TABLE IF EXISTS streaming_sql_golden_vector_enabled_sink;

CREATE TABLE streaming_sql_golden_vector_enabled_source (v INT) USING parquet;
INSERT INTO streaming_sql_golden_vector_enabled_source VALUES (1), (2);

CREATE TABLE streaming_sql_golden_vector_enabled_sink (v INT) USING parquet;

CREATE FLOW streaming_sql_golden_vector_enabled_flow AS
INSERT INTO streaming_sql_golden_vector_enabled_sink BY NAME
SELECT CAST(v AS VECTOR(3, FLOAT)) AS v
FROM STREAM(streaming_sql_golden_vector_enabled_source);

REFRESH FLOW streaming_sql_golden_vector_enabled_flow;

DROP TABLE streaming_sql_golden_vector_enabled_source;
DROP TABLE streaming_sql_golden_vector_enabled_sink;

SET spark.sql.vectorType.enabled = false;

DROP TABLE IF EXISTS streaming_sql_golden_vector_disabled_source;
DROP TABLE IF EXISTS streaming_sql_golden_vector_disabled_sink;

CREATE TABLE streaming_sql_golden_vector_disabled_source (v INT) USING parquet;
INSERT INTO streaming_sql_golden_vector_disabled_source VALUES (1), (2);

CREATE TABLE streaming_sql_golden_vector_disabled_sink (v INT) USING parquet;

CREATE FLOW streaming_sql_golden_vector_disabled_flow AS
INSERT INTO streaming_sql_golden_vector_disabled_sink BY NAME
SELECT CAST(v AS VECTOR(3, FLOAT)) AS v
FROM STREAM(streaming_sql_golden_vector_disabled_source);

DROP TABLE streaming_sql_golden_vector_disabled_source;
DROP TABLE streaming_sql_golden_vector_disabled_sink;
