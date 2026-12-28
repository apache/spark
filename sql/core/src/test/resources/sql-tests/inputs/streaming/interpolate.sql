-- The INTERPOLATE functions are not supported on streaming input, so a streaming flow that uses
-- them fails during analysis.
SET spark.sql.interpolateFunctions.enabled = true;

DROP TABLE IF EXISTS streaming_sql_golden_interpolate_source;
DROP TABLE IF EXISTS streaming_sql_golden_interpolate_sink;

CREATE TABLE streaming_sql_golden_interpolate_source (ts TIMESTAMP_NTZ, v INT) USING parquet;
INSERT INTO streaming_sql_golden_interpolate_source VALUES
  (TIMESTAMP_NTZ '2024-01-01 00:00:00', 1),
  (TIMESTAMP_NTZ '2024-01-01 00:05:00', NULL),
  (TIMESTAMP_NTZ '2024-01-01 00:10:00', 3);

CREATE TABLE streaming_sql_golden_interpolate_sink (ts TIMESTAMP_NTZ, v INT) USING parquet;

CREATE FLOW streaming_sql_golden_interpolate_flow AS
INSERT INTO streaming_sql_golden_interpolate_sink BY NAME
SELECT ts, INTERPOLATE_FFILL(v) OVER (ORDER BY ts) AS v
FROM STREAM(streaming_sql_golden_interpolate_source);

REFRESH FLOW streaming_sql_golden_interpolate_flow;

SELECT * FROM streaming_sql_golden_interpolate_sink ORDER BY ts;

DROP TABLE streaming_sql_golden_interpolate_source;
DROP TABLE streaming_sql_golden_interpolate_sink;
