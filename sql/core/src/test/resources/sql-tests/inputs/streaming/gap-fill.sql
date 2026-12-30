-- GAP FILL is not supported on streaming input, so a streaming flow that uses it fails during
-- analysis.
SET spark.sql.gapFillRelationOperator.enabled = true;

DROP TABLE IF EXISTS streaming_sql_golden_gap_fill_source;
DROP TABLE IF EXISTS streaming_sql_golden_gap_fill_sink;

CREATE TABLE streaming_sql_golden_gap_fill_source (p STRING, ts TIMESTAMP_NTZ, v INT) USING parquet;
INSERT INTO streaming_sql_golden_gap_fill_source
VALUES ('p1', TIMESTAMP_NTZ '2026-01-01 00:00:00', 90), ('p1', TIMESTAMP_NTZ '2026-01-01 00:45:00', 75);

CREATE TABLE streaming_sql_golden_gap_fill_sink (p STRING, ts TIMESTAMP_NTZ, v INT) USING parquet;

CREATE FLOW streaming_sql_golden_gap_fill_flow AS
INSERT INTO streaming_sql_golden_gap_fill_sink BY NAME
SELECT * FROM STREAM(streaming_sql_golden_gap_fill_source)
GAP FILL (PARTITION BY p ORDER BY ts BIN WIDTH INTERVAL 15 MINUTES);

REFRESH FLOW streaming_sql_golden_gap_fill_flow;

SELECT * FROM streaming_sql_golden_gap_fill_sink ORDER BY ts;

DROP TABLE streaming_sql_golden_gap_fill_source;
DROP TABLE streaming_sql_golden_gap_fill_sink;
