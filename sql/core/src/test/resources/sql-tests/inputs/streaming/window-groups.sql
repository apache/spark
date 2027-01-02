-- Window functions over GROUPS frames are not supported on streaming input, like those over ROWS
-- and RANGE frames, so a streaming flow that uses one fails during analysis.
DROP TABLE IF EXISTS streaming_sql_golden_window_groups_source;
DROP TABLE IF EXISTS streaming_sql_golden_window_groups_sink;

CREATE TABLE streaming_sql_golden_window_groups_source (k INT, v INT) USING parquet;
INSERT INTO streaming_sql_golden_window_groups_source VALUES (1, 10), (1, 15), (2, 20);

CREATE TABLE streaming_sql_golden_window_groups_sink (k INT, total BIGINT) USING parquet;

CREATE FLOW streaming_sql_golden_window_groups_flow AS
INSERT INTO streaming_sql_golden_window_groups_sink BY NAME
SELECT k, SUM(v) OVER (ORDER BY k GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS total
FROM STREAM(streaming_sql_golden_window_groups_source);

REFRESH FLOW streaming_sql_golden_window_groups_flow;

SELECT * FROM streaming_sql_golden_window_groups_sink ORDER BY k;

DROP TABLE streaming_sql_golden_window_groups_source;
DROP TABLE streaming_sql_golden_window_groups_sink;
