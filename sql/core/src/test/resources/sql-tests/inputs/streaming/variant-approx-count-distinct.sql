CREATE TABLE variant_approx_count_distinct_source (
  event_time TIMESTAMP, v VARIANT) USING parquet;
INSERT INTO variant_approx_count_distinct_source
SELECT event_time, parse_json(json) FROM VALUES
  (TIMESTAMP '2024-01-01 00:00:01', '1'),
  (TIMESTAMP '2024-01-01 00:00:05', '2')
AS t(event_time, json);

CREATE TABLE variant_approx_count_distinct_sink (
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  distinct_values BIGINT) USING parquet;

CREATE FLOW variant_approx_count_distinct_flow AS
INSERT INTO variant_approx_count_distinct_sink BY NAME
SELECT
  window(event_time, '1 minute').start AS window_start,
  window(event_time, '1 minute').end AS window_end,
  approx_count_distinct(v) AS distinct_values
FROM STREAM(variant_approx_count_distinct_source)
  WATERMARK event_time DELAY OF INTERVAL 10 SECONDS
GROUP BY window(event_time, '1 minute');

REFRESH FLOW variant_approx_count_distinct_flow;

SELECT * FROM variant_approx_count_distinct_sink ORDER BY window_start;

-- 1.0 is the value 1 in another encoding. It arrives in a micro-batch of its own, before the
-- watermark passes its window, so the state must count it together with the 1 from before.
INSERT INTO variant_approx_count_distinct_source
SELECT TIMESTAMP '2024-01-01 00:00:09', parse_json('1.0');

REFRESH FLOW variant_approx_count_distinct_flow;

SELECT * FROM variant_approx_count_distinct_sink ORDER BY window_start;

-- This row moves the watermark past the first window, which is then written with a count of 2.
INSERT INTO variant_approx_count_distinct_source
SELECT TIMESTAMP '2024-01-01 00:10:00', parse_json('0');

REFRESH FLOW variant_approx_count_distinct_flow;

SELECT * FROM variant_approx_count_distinct_sink ORDER BY window_start;

DROP TABLE variant_approx_count_distinct_source;
DROP TABLE variant_approx_count_distinct_sink;
