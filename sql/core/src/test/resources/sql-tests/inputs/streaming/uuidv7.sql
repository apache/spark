DROP TABLE IF EXISTS streaming_sql_golden_uuidv7_source;
DROP TABLE IF EXISTS streaming_sql_golden_uuidv7_sink;

CREATE TABLE streaming_sql_golden_uuidv7_source (id INT) USING parquet;
INSERT INTO streaming_sql_golden_uuidv7_source VALUES (1), (2);

CREATE TABLE streaming_sql_golden_uuidv7_sink (id INT, u STRING) USING parquet;

CREATE FLOW streaming_sql_golden_uuidv7_flow AS
INSERT INTO streaming_sql_golden_uuidv7_sink BY NAME
SELECT id, uuidv7() AS u
FROM STREAM(streaming_sql_golden_uuidv7_source);

REFRESH FLOW streaming_sql_golden_uuidv7_flow;

INSERT INTO streaming_sql_golden_uuidv7_source VALUES (3), (4);
REFRESH FLOW streaming_sql_golden_uuidv7_flow;

SELECT
  id,
  length(u) = 36 AS valid_length,
  u RLIKE '^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$' AS valid_uuidv7
FROM streaming_sql_golden_uuidv7_sink
ORDER BY id;

SELECT count(*) AS total_rows, count(DISTINCT u) AS distinct_uuids
FROM streaming_sql_golden_uuidv7_sink;

DROP TABLE streaming_sql_golden_uuidv7_source;
DROP TABLE streaming_sql_golden_uuidv7_sink;
