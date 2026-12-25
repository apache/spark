SET spark.sql.uuidType.enabled=true;

-- Stateless projection only: no UUID columns in storage or streaming state.
DROP TABLE IF EXISTS streaming_sql_golden_uuid_functions_source;
DROP TABLE IF EXISTS streaming_sql_golden_uuid_functions_sink;

CREATE TABLE streaming_sql_golden_uuid_functions_source (id INT) USING parquet;
INSERT INTO streaming_sql_golden_uuid_functions_source VALUES (1), (2);
CREATE TABLE streaming_sql_golden_uuid_functions_sink (
  id INT, v4 SMALLINT, v7 SMALLINT, has_time BOOLEAN) USING parquet;

CREATE FLOW streaming_sql_golden_uuid_functions_flow AS
INSERT INTO streaming_sql_golden_uuid_functions_sink BY NAME
SELECT id, uuid_extract_version(uuidv4(42)) AS v4,
       uuid_extract_version(uuidv7()) AS v7,
       uuid_extract_timestamp(uuidv7()) IS NOT NULL AS has_time
FROM STREAM(streaming_sql_golden_uuid_functions_source);

REFRESH FLOW streaming_sql_golden_uuid_functions_flow;
SELECT * FROM streaming_sql_golden_uuid_functions_sink ORDER BY id;

DROP TABLE streaming_sql_golden_uuid_functions_source;
DROP TABLE streaming_sql_golden_uuid_functions_sink;
SET spark.sql.uuidType.enabled=false;
