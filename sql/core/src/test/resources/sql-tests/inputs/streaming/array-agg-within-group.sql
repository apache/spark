DROP TABLE IF EXISTS streaming_sql_golden_array_agg_events;
DROP TABLE IF EXISTS streaming_sql_golden_array_agg_sink;

CREATE TABLE streaming_sql_golden_array_agg_events (
  event_time TIMESTAMP, user_id INT, page STRING) USING parquet;
INSERT INTO streaming_sql_golden_array_agg_events VALUES
  (TIMESTAMP '2024-01-01 00:00:05', 1, 'c'),
  (TIMESTAMP '2024-01-01 00:00:01', 1, 'a'),
  (TIMESTAMP '2024-01-01 00:00:02', 2, 'x'),
  (TIMESTAMP '2024-01-01 00:01:02', 1, 'd');

CREATE TABLE streaming_sql_golden_array_agg_sink (
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  user_id INT,
  pages ARRAY<STRING>) USING parquet;

CREATE FLOW streaming_sql_golden_array_agg_flow AS
INSERT INTO streaming_sql_golden_array_agg_sink BY NAME
SELECT
  window(event_time, '1 minute').start AS window_start,
  window(event_time, '1 minute').end AS window_end,
  user_id,
  array_agg(page) WITHIN GROUP (ORDER BY event_time) AS pages
FROM STREAM(streaming_sql_golden_array_agg_events)
  WATERMARK event_time DELAY OF INTERVAL 10 SECONDS
GROUP BY window(event_time, '1 minute'), user_id;

REFRESH FLOW streaming_sql_golden_array_agg_flow;

SELECT *
FROM streaming_sql_golden_array_agg_sink
ORDER BY window_start, user_id;

-- 'b' arrives in a later batch, but it is placed by event_time between 'a' and 'c'.
INSERT INTO streaming_sql_golden_array_agg_events VALUES
  (TIMESTAMP '2024-01-01 00:00:03', 1, 'b'),
  (TIMESTAMP '2024-01-01 00:10:00', 0, '__watermark__');

REFRESH FLOW streaming_sql_golden_array_agg_flow;

SELECT *
FROM streaming_sql_golden_array_agg_sink
ORDER BY window_start, user_id;

DROP TABLE streaming_sql_golden_array_agg_events;
DROP TABLE streaming_sql_golden_array_agg_sink;
